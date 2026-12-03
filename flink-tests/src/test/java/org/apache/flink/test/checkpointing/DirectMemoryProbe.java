/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.test.checkpointing;

import com.sun.management.HotSpotDiagnosticMXBean;

import java.io.File;
import java.io.IOException;
import java.io.PrintWriter;
import java.lang.management.BufferPoolMXBean;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryUsage;
import java.util.List;

/**
 * Temporary measurement helper (FLINK-41248 investigation, not for merging): samples JDK direct
 * memory, heap and GC state every {@code dmprobe.periodMs} ms into {@code
 * target/dmprobe-<pid>.csv}, tagged with the current test phase.
 *
 * <p>With {@code -Ddmprobe.intervene=true} it additionally forces a full GC plus a live-only heap
 * dump the first times direct memory exceeds 90% of the limit, and logs the direct memory before
 * and after. Without it the probe only observes.
 */
final class DirectMemoryProbe {

    private static final long PERIOD_MS = Long.getLong("dmprobe.periodMs", 100L);
    private static final boolean INTERVENE = Boolean.getBoolean("dmprobe.intervene");
    private static final double THRESHOLD = 0.90;
    private static final int MAX_INTERVENTIONS = 3;

    private static volatile String phase = "-";
    private static volatile boolean running;
    private static Thread thread;
    private static PrintWriter out;
    private static long startNanos;
    private static long limitBytes;
    private static int interventions;

    private DirectMemoryProbe() {}

    static synchronized void start() {
        if (running) {
            return;
        }
        try {
            final File dir = new File("target");
            dir.mkdirs();
            final long pid = ProcessHandle.current().pid();
            out = new PrintWriter(new File(dir, "dmprobe-" + pid + ".csv"), "UTF-8");
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
        startNanos = System.nanoTime();
        limitBytes = resolveLimit();
        write(
                "HEADER",
                "java="
                        + System.getProperty("java.version")
                        + " os="
                        + System.getProperty("os.name")
                        + "/"
                        + System.getProperty("os.arch")
                        + " cpus="
                        + Runtime.getRuntime().availableProcessors()
                        + " maxHeap="
                        + Runtime.getRuntime().maxMemory()
                        + " directLimit="
                        + limitBytes
                        + " intervene="
                        + INTERVENE
                        + " exp.networkMb="
                        + System.getProperty("exp.networkMb")
                        + " exp.gcAfterCluster="
                        + System.getProperty("exp.gcAfterCluster")
                        + " args="
                        + ManagementFactory.getRuntimeMXBean().getInputArguments());
        running = true;
        thread = new Thread(DirectMemoryProbe::loop, "dmprobe");
        thread.setDaemon(true);
        thread.start();
    }

    static synchronized void stop() {
        if (!running) {
            return;
        }
        running = false;
        try {
            thread.join(2000);
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
        }
        sample("FINAL");
        out.close();
    }

    static void event(String text) {
        phase = text;
        if (running) {
            sample("EVENT");
        }
    }

    private static long resolveLimit() {
        for (String arg : ManagementFactory.getRuntimeMXBean().getInputArguments()) {
            if (arg.startsWith("-XX:MaxDirectMemorySize=")) {
                final String v = arg.substring("-XX:MaxDirectMemorySize=".length()).toLowerCase();
                final long n = Long.parseLong(v.replaceAll("[^0-9]", ""));
                if (v.endsWith("g")) {
                    return n << 30;
                } else if (v.endsWith("m")) {
                    return n << 20;
                } else if (v.endsWith("k")) {
                    return n << 10;
                }
                return n;
            }
        }
        return Runtime.getRuntime().maxMemory();
    }

    private static void loop() {
        while (running) {
            final long used = sample("S");
            if (INTERVENE
                    && interventions < MAX_INTERVENTIONS
                    && used >= (long) (THRESHOLD * limitBytes)) {
                intervene();
            }
            try {
                Thread.sleep(PERIOD_MS);
            } catch (InterruptedException e) {
                return;
            }
        }
    }

    private static void intervene() {
        interventions++;
        write("INTERVENE", "direct memory >= 90% of limit, forcing full GC via live heap dump");
        sample("BEFORE");
        try {
            final long pid = ProcessHandle.current().pid();
            ManagementFactory.getPlatformMXBean(HotSpotDiagnosticMXBean.class)
                    .dumpHeap("target/dm-" + pid + "-" + interventions + ".hprof", true);
        } catch (Exception e) {
            write("ERROR", "dumpHeap failed: " + e);
        }
        for (int i = 0; i < 5; i++) {
            try {
                Thread.sleep(200);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            sample("AFTER+" + (i + 1) * 200 + "ms");
        }
    }

    private static long sample(String kind) {
        long used = -1;
        long cap = -1;
        long count = -1;
        for (BufferPoolMXBean pool : ManagementFactory.getPlatformMXBeans(BufferPoolMXBean.class)) {
            if ("direct".equals(pool.getName())) {
                used = pool.getMemoryUsed();
                cap = pool.getTotalCapacity();
                count = pool.getCount();
            }
        }
        final MemoryUsage heap = ManagementFactory.getMemoryMXBean().getHeapMemoryUsage();
        long gcCount = 0;
        long gcMs = 0;
        final List<GarbageCollectorMXBean> gcs = ManagementFactory.getGarbageCollectorMXBeans();
        for (GarbageCollectorMXBean gc : gcs) {
            gcCount += Math.max(0, gc.getCollectionCount());
            gcMs += Math.max(0, gc.getCollectionTime());
        }
        write(
                kind,
                "used="
                        + used
                        + ",cap="
                        + cap
                        + ",count="
                        + count
                        + ",heapUsed="
                        + heap.getUsed()
                        + ",heapCommitted="
                        + heap.getCommitted()
                        + ",gcCount="
                        + gcCount
                        + ",gcMs="
                        + gcMs
                        + ",netty="
                        + SharedPoolNettyShuffleServiceFactory.nettyAllocatedBytes());
        return used;
    }

    private static synchronized void write(String kind, String text) {
        if (out == null) {
            return;
        }
        final long ms = (System.nanoTime() - startNanos) / 1_000_000L;
        out.println(ms + "\t" + kind + "\t" + phase + "\t" + text);
        out.flush();
    }
}
