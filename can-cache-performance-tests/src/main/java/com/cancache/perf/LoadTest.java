package com.cancache.perf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;

/** Closed-loop load, with an optional shared SET schedule to express a byte target. */
public final class LoadTest {
    private final Config config;
    private final String runId = UUID.randomUUID().toString().replace("-", "").substring(0, 12);
    private final Metrics warmup = new Metrics();
    private final Metrics measured = new Metrics();
    private final List<Worker> workers = new ArrayList<>();
    private volatile boolean stopped;
    private volatile long measuredStart, measuredEnd, finished;
    private final AtomicLong writeSlots = new AtomicLong();

    LoadTest(Config config) { this.config = config; }

    public static void main(String[] args) {
        if (Arrays.asList(args).contains("--help")) {
            System.out.print(Config.usage());
            return;
        }
        Config config;
        try { config = Config.parse(args); }
        catch (IllegalArgumentException e) {
            System.err.println(e.getMessage());
            System.err.print(Config.usage());
            System.exit(2);
            return;
        }
        try { System.exit(new LoadTest(config).run()); }
        catch (Exception e) {
            System.err.println("Performance test failed: " + e);
            System.exit(1);
        }
    }

    int run() throws Exception {
        Instant startedAt = Instant.now();
        List<String> failures = new ArrayList<>();
        Thread shutdownHook = new Thread(() -> {
            stopped = true;
            for (Worker worker : workers) worker.close();
            try { writeReport(startedAt, List.of("Interrupted before test completed"), true); }
            catch (IOException e) { System.err.println("Could not write interrupted report: " + e); }
        }, "performance-shutdown");
        for (int id = 0; id < config.workers(); id++) workers.add(new Worker(id));
        Runtime.getRuntime().addShutdownHook(shutdownHook);
        System.out.printf(Locale.ROOT,
                "[performance] %s %s:%d workers=%d value=%d bytes pool=%.2f MiB target=%.3f GB duration=%.2fs warmup=%.2fs%n",
                config.profile(), config.host(), config.port(), config.workers(), config.payloadSize(),
                (double) config.workers() * config.keysPerWorker() * config.payloadSize() / 1048576,
                config.targetBytes() / 1_000_000_000.0, config.durationSeconds(), config.warmupSeconds());
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            try {
                List<Future<?>> prepared = new ArrayList<>();
                for (Worker worker : workers) prepared.add(executor.submit(() -> { worker.prepare(); return null; }));
                for (Future<?> future : prepared) future.get();
                if (config.warmupSeconds() > 0) {
                    System.out.println("[warmup] Preparation and warmup are excluded from measured byte/latency totals.");
                    executePhase(executor, warmup, config.warmupSeconds(), false);
                }
                // Reset per-phase mix and key cursors; retain successfully acknowledged values.
                writeSlots.set(0);
                System.out.println("[measure] Starting measured request window.");
                executePhase(executor, measured, config.durationSeconds(), true);
            } catch (Exception e) {
                failures.add("Preparation/execution failed: " + rootCause(e));
                stopped = true;
                for (Worker worker : workers) worker.close();
            } finally {
                for (Worker worker : workers) worker.close();
            }
        } finally {
            Runtime.getRuntime().removeShutdownHook(shutdownHook);
        }
        finished = System.nanoTime();
        Map<String, Object> stats = measured.snapshot(measuredSeconds());
        failures.addAll(gateFailures(config, stats));
        if (((Number) warmup.snapshot(config.warmupSeconds()).get("errors")).longValue() != 0)
            failures.add("Warmup contained failed requests");
        writeReport(startedAt, failures, false);
        printProgress(stats, measuredSeconds());
        System.out.println("[result] " + (failures.isEmpty() ? "PASS" : "FAIL: " + String.join("; ", failures))
                + " -> " + config.resultFile().toAbsolutePath());
        return failures.isEmpty() ? 0 : 1;
    }

    private void executePhase(ExecutorService executor, Metrics metrics, double seconds, boolean measurement) throws Exception {
        long phaseStart = System.nanoTime();
        long phaseEnd = phaseStart + (long) (seconds * 1_000_000_000L);
        if (measurement) { measuredStart = phaseStart; measuredEnd = phaseEnd; }
        CountDownLatch done = new CountDownLatch(workers.size());
        List<Future<?>> pending = new ArrayList<>();
        for (Worker worker : workers) {
            pending.add(executor.submit(() -> {
                try { worker.load(metrics, phaseStart, phaseEnd, measurement); }
                finally { done.countDown(); }
            }));
        }
        while (!done.await((long) (config.reportSeconds() * 1000), TimeUnit.MILLISECONDS)) {
            if (measurement) {
                double elapsed = (System.nanoTime() - phaseStart) / 1_000_000_000.0;
                printProgress(metrics.snapshot(elapsed), elapsed);
            }
        }
        for (Future<?> future : pending) future.get();
        // Target-limited workers can finish just before the window ends; preserve the promised denominator.
        sleepUntil(phaseEnd);
    }

    static List<String> gateFailures(Config config, Map<String, Object> stats) {
        List<String> failures = new ArrayList<>();
        if (((Number) stats.get("successes")).longValue() == 0) failures.add("No successful measured requests");
        if (((Number) stats.get("errorRate")).doubleValue() > config.maxErrorRate()) failures.add("Error-rate limit exceeded");
        if (((Number) stats.get("withinWindowSetPayloadBytes")).longValue() < config.targetBytes())
            failures.add("SET payload target was not acknowledged within the measured window");
        if (config.maxP95Millis() > 0 && ((Number) stats.get("latencyP95Millis")).doubleValue() > config.maxP95Millis())
            failures.add("p95 latency limit exceeded");
        if (config.maxP99Millis() > 0 && ((Number) stats.get("latencyP99Millis")).doubleValue() > config.maxP99Millis())
            failures.add("p99 latency limit exceeded");
        if (((Number) stats.get("successfulOpsPerSecond")).doubleValue() < config.minOpsPerSecond())
            failures.add("Minimum throughput not reached");
        return failures;
    }

    private void printProgress(Map<String, Object> stats, double seconds) {
        System.out.printf(Locale.ROOT, "[%.1fs] SET=%.3f GB GET=%.3f GB %.2f MB/s %.0f ops/s errors=%s p50/p95/p99=%.2f/%.2f/%.2f ms%n",
                seconds, number(stats, "successfulSetPayloadBytes") / 1_000_000_000,
                number(stats, "successfulGetPayloadBytes") / 1_000_000_000,
                number(stats, "setPayloadMBPerSecond"), number(stats, "successfulOpsPerSecond"), stats.get("errors"),
                number(stats, "latencyP50Millis"), number(stats, "latencyP95Millis"), number(stats, "latencyP99Millis"));
    }

    private static double number(Map<String, Object> stats, String name) { return ((Number) stats.get(name)).doubleValue(); }

    private double measuredSeconds() {
        if (measuredStart == 0) return 0;
        long end = finished == 0 ? System.nanoTime() : finished;
        return Math.max(0, (end - measuredStart) / 1_000_000_000.0);
    }

    private void writeReport(Instant startedAt, List<String> failures, boolean interrupted) throws IOException {
        Map<String, Object> report = new LinkedHashMap<>();
        report.put("schemaVersion", 1);
        report.put("runId", runId);
        report.put("startedAt", startedAt.toString());
        report.put("passed", failures.isEmpty());
        report.put("interrupted", interrupted);
        report.put("failures", failures);
        Map<String, Object> settings = new LinkedHashMap<>();
        settings.put("profile", config.profile()); settings.put("host", config.host()); settings.put("port", config.port());
        settings.put("workers", config.workers()); settings.put("payloadBytes", config.payloadSize());
        settings.put("keysPerWorker", config.keysPerWorker()); settings.put("readPercent", config.readPercent());
        settings.put("reconnectEveryRequests", config.reconnectEvery()); settings.put("ttlSeconds", config.ttlSeconds());
        settings.put("targetSetPayloadBytes", config.targetBytes()); settings.put("warmupSeconds", config.warmupSeconds());
        settings.put("requestWindowSeconds", config.durationSeconds()); settings.put("maxErrorRate", config.maxErrorRate());
        settings.put("maxP95Millis", config.maxP95Millis()); settings.put("maxP99Millis", config.maxP99Millis());
        settings.put("minOpsPerSecond", config.minOpsPerSecond()); settings.put("connectTimeoutMillis", config.connectTimeoutMillis());
        settings.put("readTimeoutMillis", config.readTimeoutMillis());
        report.put("configuration", settings);
        report.put("elapsedSecondsIncludingDrain", measuredSeconds());
        report.put("drainSeconds", measuredStart == 0 ? 0 : Math.max(0, measuredSeconds() - config.durationSeconds()));
        report.put("latencyDefinition", "All attempted measured requests, including errors, connection setup, and in-flight drain; pacing excluded. Histogram upper bounds: 1 us resolution below 64 us, at most 1.563% thereafter. Closed-loop, no coordinated-omission correction.");
        report.put("byteDefinition", "Only acknowledged SET and exactly verified GET value bytes. Protocol and replication excluded. Target uses only SET acknowledgements received before the measured window closes.");
        report.put("warmup", warmup.snapshot(config.warmupSeconds()));
        report.put("measurement", measured.snapshot(measuredSeconds()));
        Files.createDirectories(config.resultFile().toAbsolutePath().getParent());
        Files.writeString(config.resultFile(), Json.encode(report) + "\n", StandardCharsets.UTF_8);
    }

    private static Throwable rootCause(Throwable error) {
        while (error.getCause() != null) error = error.getCause();
        return error;
    }

    private void sleepUntil(long deadline) {
        while (!stopped && !Thread.currentThread().isInterrupted()) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) return;
            LockSupport.parkNanos(Math.min(remaining, 100_000_000));
        }
    }

    private final class Worker {
        private final int id;
        private final byte[] payload = new byte[config.payloadSize()];
        private final long[] versions = new long[config.keysPerWorker()];
        private final String[] keys = new String[config.keysPerWorker()];
        private volatile MemcachedClient client;
        private long operations;

        Worker(int id) {
            this.id = id;
            Random random = new Random(id);
            for (int i = 0; i < payload.length; i++) payload[i] = (byte) ('a' + random.nextInt(26));
            payload[payload.length - 4] = '\r'; payload[payload.length - 3] = '\n';
            for (int i = 0; i < keys.length; i++) keys[i] = "perf-" + runId + "-" + id + "-" + i;
        }

        void prepare() throws IOException {
            connect();
            for (int key = 0; key < keys.length; key++) {
                stamp(key, 0);
                client.set(keys[key], payload, config.ttlSeconds());
            }
            // Force a new agent route before checking seeded values; no preparation retries.
            close(); connect();
            for (int key = 0; key < keys.length; key++) { stamp(key, 0); client.get(keys[key], payload); }
        }

        void load(Metrics metrics, long start, long end, boolean measurement) {
            long writeCursor = 0, readCursor = 0;
            // Independent deterministic offset preserves the requested ratio while avoiding a write-only startup burst.
            int mix = id % 100;
            while (!stopped && System.nanoTime() < end) {
                mix += config.readPercent();
                boolean write = mix < 100;
                if (!write) mix -= 100;
                if (write && measurement && config.targetBytes() > 0) {
                    long slots = (config.targetBytes() + config.payloadSize() - 1) / config.payloadSize();
                    long slot = writeSlots.getAndIncrement();
                    if (slot >= slots) break;
                    long due = start + (long) (slot * (double) (end - start) * 0.98 / slots);
                    sleepUntil(due);
                }
                if (stopped || System.nanoTime() >= end) break;
                int key = (int) ((write ? writeCursor++ : readCursor++) % keys.length);
                long version = versions[key] + (write ? 1 : 0);
                stamp(key, version);
                Throwable error = null;
                long requestStart = System.nanoTime();
                try {
                    if (client == null || (config.reconnectEvery() > 0 && operations >= config.reconnectEvery())) {
                        close(); connect(); operations = 0;
                    }
                    operations++;
                    if (write) { client.set(keys[key], payload, config.ttlSeconds()); versions[key] = version; }
                    else client.get(keys[key], payload);
                } catch (IOException e) {
                    error = e;
                    close();
                }
                long completed = System.nanoTime();
                metrics.record(write, payload.length, completed - requestStart, completed <= end, error);
                // Count failures; reopen for the next operation, never retry or hide the failed operation.
                if (error != null) sleepUntil(Math.min(end, completed + 10_000_000));
            }
        }

        private void stamp(int key, long version) {
            Arrays.fill(payload, 0, 60, (byte) ' ');
            byte[] marker = (runId + ":" + id + ":" + key + ":" + version).getBytes(StandardCharsets.US_ASCII);
            System.arraycopy(marker, 0, payload, 0, marker.length);
        }

        private void connect() throws IOException { client = new MemcachedClient(config); }

        void close() {
            MemcachedClient active = client;
            client = null;
            if (active != null) try { active.close(); } catch (IOException ignored) { }
        }
    }
}
