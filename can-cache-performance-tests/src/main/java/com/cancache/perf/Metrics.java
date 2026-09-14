package com.cancache.perf;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

final class Metrics {
    private long attempts, successes, errors, writes, reads, writeBytes, readBytes, withinWindowWriteBytes, lateCompletions;
    private long latencyNanos, maxLatencyNanos;
    private final long[] histogram = new long[4096];
    private final List<String> errorExamples = new ArrayList<>();

    synchronized void record(boolean write, int bytes, long nanos, boolean withinWindow, Throwable error) {
        attempts++;
        latencyNanos += nanos;
        maxLatencyNanos = Math.max(maxLatencyNanos, nanos);
        histogram[bucket(Math.max(1, (nanos + 999) / 1000))]++;
        if (!withinWindow) lateCompletions++;
        if (error == null) {
            successes++;
            if (write) {
                writes++;
                writeBytes += bytes;
                if (withinWindow) withinWindowWriteBytes += bytes;
            } else {
                reads++;
                readBytes += bytes;
            }
        } else {
            errors++;
            if (errorExamples.size() < 10) errorExamples.add(error.getClass().getSimpleName() + ": " + error.getMessage());
        }
    }

    synchronized Map<String, Object> snapshot(double elapsedSeconds) {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("attempts", attempts);
        result.put("successes", successes);
        result.put("errors", errors);
        result.put("errorRate", attempts == 0 ? 0.0 : (double) errors / attempts);
        result.put("successfulSets", writes);
        result.put("successfulGets", reads);
        result.put("successfulSetPayloadBytes", writeBytes);
        result.put("successfulGetPayloadBytes", readBytes);
        result.put("withinWindowSetPayloadBytes", withinWindowWriteBytes);
        result.put("lateCompletions", lateCompletions);
        result.put("successfulOpsPerSecond", elapsedSeconds <= 0 ? 0.0 : successes / elapsedSeconds);
        result.put("setPayloadMBPerSecond", elapsedSeconds <= 0 ? 0.0 : writeBytes / elapsedSeconds / 1_000_000);
        result.put("latencyMeanMillis", attempts == 0 ? 0.0 : (double) latencyNanos / attempts / 1_000_000);
        result.put("latencyP50Millis", percentile(0.50));
        result.put("latencyP95Millis", percentile(0.95));
        result.put("latencyP99Millis", percentile(0.99));
        result.put("latencyMaxMillis", maxLatencyNanos / 1_000_000.0);
        result.put("errorExamples", List.copyOf(errorExamples));
        return result;
    }

    private static int bucket(long micros) {
        if (micros < 64) return (int) micros;
        int shift = 63 - Long.numberOfLeadingZeros(micros) - 6;
        return 64 + shift * 64 + (int) (micros >> shift) - 64;
    }

    private double percentile(double quantile) {
        if (attempts == 0) return 0;
        long rank = (long) Math.ceil(attempts * quantile), seen = 0;
        for (int i = 0; i < histogram.length; i++) {
            seen += histogram[i];
            if (seen >= rank) {
                if (i < 64) return i / 1000.0;
                int shift = (i - 64) / 64;
                long upperMicros = ((65L + (i - 64) % 64) << shift) - 1;
                return upperMicros / 1000.0;
            }
        }
        throw new IllegalStateException("Missing latency sample");
    }
}
