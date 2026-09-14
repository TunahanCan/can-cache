package com.cancache.perf;

import org.junit.jupiter.api.Test;
import java.io.IOException;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class MetricsTest {
    @Test void countsOnlyAcknowledgedPayloadAndSeparatesLateCompletions() {
        Metrics metrics = new Metrics();
        metrics.record(true, 256, 1_000_000, true, null);
        metrics.record(false, 256, 2_000_000, true, null);
        metrics.record(true, 256, 3_000_000, false, null);
        metrics.record(true, 256, 4_000_000, true, new IOException("Lost acknowledgement"));
        Map<String, Object> result = metrics.snapshot(2);
        assertEquals(4L, result.get("attempts"));
        assertEquals(3L, result.get("successes"));
        assertEquals(1L, result.get("errors"));
        assertEquals(512L, result.get("successfulSetPayloadBytes"));
        assertEquals(256L, result.get("withinWindowSetPayloadBytes"));
        assertEquals(256L, result.get("successfulGetPayloadBytes"));
        assertEquals(1L, result.get("lateCompletions"));
        assertEquals(0.25, result.get("errorRate"));
        assertEquals(1.5, result.get("successfulOpsPerSecond"));
        assertEquals(2.5, result.get("latencyMeanMillis"));
    }

    @Test void percentilesUseAllRequestsAndStayWithinDocumentedError() {
        Metrics metrics = new Metrics();
        for (int i = 1; i <= 100; i++) metrics.record(true, 64, i * 1_000_000L, true, null);
        var snapshot = metrics.snapshot(1);
        for (var pair : Map.of("latencyP50Millis", 50.0, "latencyP95Millis", 95.0, "latencyP99Millis", 99.0).entrySet()) {
            double actual = ((Number) snapshot.get(pair.getKey())).doubleValue();
            assertTrue(actual >= pair.getValue() && actual <= pair.getValue() * 1.01563 + 0.001,
                    pair.getKey() + "=" + actual);
        }
    }

    @Test void gatesRejectEmptyErrorsLateTargetsAndLatencyOrThroughputBreaches() {
        Config strict = Config.parse("--target-gb", "0.000000128", "--min-ops", "5", "--max-p95-ms", "1", "--max-p99-ms", "1");
        Metrics metrics = new Metrics();
        assertTrue(LoadTest.gateFailures(strict, metrics.snapshot(1)).stream().anyMatch(s -> s.contains("No successful")));
        metrics.record(true, 128, 2_000_000, false, null);
        metrics.record(false, 128, 2_000_000, true, new IOException("bad value"));
        assertEquals(5, LoadTest.gateFailures(strict, metrics.snapshot(1)).size());
        Config tolerant = Config.parse("--max-error-rate", "0.5");
        assertTrue(LoadTest.gateFailures(tolerant, metrics.snapshot(1)).isEmpty());
    }
}
