package com.cancache.agent.cluster;

import com.cancache.agent.cluster.handoff.HandoffRejectedException;
import com.cancache.agent.metric.MetricsRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

class HintedHandoffLimitsTest {
    private static HintedHandoffService.Settings limits(int perNode, int total, long perNodeBytes,
                                                       long bytes, int nodes, Duration age) {
        return new HintedHandoffService.Settings(perNode, total, perNodeBytes, bytes, nodes, age);
    }

    @Test
    void prolongedOutageRejectsNewWorkWithoutEvictingAcceptedHints() {
        MetricsRegistry metrics = new MetricsRegistry();
        var handoff = new HintedHandoffService(metrics,
                limits(32, 64, 100_000, 200_000, 4, Duration.ofHours(1)));
        RecordingNode target = new RecordingNode() {
            @Override public boolean set(String key, String value, Duration ttl) {
                throw new IllegalStateException("node offline");
            }
        };
        for (int i = 0; i < 5_000; i++) {
            String key = "key-" + i;
            if (i < 32) handoff.recordSet("node", key, "payload", null);
            else assertThrows(HandoffRejectedException.class, () -> handoff.recordSet("node", key, "payload", null));
            if (i % 100 == 0) handoff.replay("node", target);
        }
        assertEquals(32, handoff.snapshot().hints());
        assertEquals(1, handoff.snapshot().nodes());
        assertTrue(handoff.snapshot().bytes() <= 100_000);
        assertEquals(4_968, metrics.counter("hinted_handoff_rejected_total").get());
        RecordingNode recovered = new RecordingNode();
        handoff.replay("node", recovered);
        assertEquals(32, recovered.values.size());
        assertTrue(recovered.values.containsKey("key-0"));
        assertTrue(recovered.values.containsKey("key-31"));
        assertEquals(new HintedHandoffService.Snapshot(0, 0, 0, 0), handoff.snapshot());
    }

    @Test
    void countAndNodeCardinalityLimitsAreGlobalAndCapacityIsReusable() {
        var handoff = new HintedHandoffService(null,
                limits(2, 3, 10_000, 30_000, 2, Duration.ofHours(1)));
        handoff.recordDelete("a", "one");
        handoff.recordDelete("a", "two");
        assertEquals("node-count", assertThrows(HandoffRejectedException.class,
                () -> handoff.recordDelete("a", "three")).reason());
        handoff.recordDelete("b", "one");
        assertEquals("total-count", assertThrows(HandoffRejectedException.class,
                () -> handoff.recordDelete("b", "two")).reason());
        handoff.replay("b", new RecordingNode());
        handoff.recordDelete("c", "one");
        handoff.replay("a", new RecordingNode());
        handoff.recordDelete("d", "one");
        assertEquals("node-limit", assertThrows(HandoffRejectedException.class,
                () -> handoff.recordDelete("e", "one")).reason());
        assertEquals(2, handoff.snapshot().nodes());
    }

    @Test
    void byteBudgetsIncludeNodeMetadataAndUtf16ValuesAndRejectOversizedHints() {
        String value = "\uD83C\uDF0D".repeat(50);
        var handoff = new HintedHandoffService(null,
                limits(10, 100, 1_100, 1_700, 10, Duration.ofHours(1)));
        handoff.recordSet("a", "key", value, null);
        long acceptedBytes = handoff.snapshot().bytes();
        assertEquals(976, acceptedBytes);
        assertEquals("node-bytes", assertThrows(HandoffRejectedException.class,
                () -> handoff.recordDelete("a", "second")).reason());
        assertEquals("total-bytes", assertThrows(HandoffRejectedException.class,
                () -> handoff.recordSet("b", "key", value, null)).reason());
        assertEquals("hint-too-large", assertThrows(HandoffRejectedException.class,
                () -> handoff.recordSet("b", "key", "x".repeat(1_000), null)).reason());
        assertEquals("hint-too-large", assertThrows(HandoffRejectedException.class,
                () -> handoff.recordDelete("n".repeat(1_000), "key")).reason());
        assertEquals(acceptedBytes, handoff.snapshot().bytes());
        assertEquals(1, handoff.snapshot().nodes());
    }

    @Test
    void onlyConsecutiveVersionedSetsCoalesceAndNewerVersionWins() {
        MetricsRegistry metrics = new MetricsRegistry();
        var handoff = new HintedHandoffService(metrics);
        String first = record(1, "first");
        String latest = record(2, "latest");
        handoff.recordSet("node", "key", first, null);
        handoff.recordSet("node", "key", latest, null);
        handoff.recordSet("node", "key", first, null);
        assertEquals(1, handoff.pendingFor("node"));
        assertEquals(2, metrics.counter("hinted_handoff_coalesced_total").get());
        assertEquals("conflicting-version", assertThrows(HandoffRejectedException.class,
                () -> handoff.recordSet("node", "key", record(2, "different"), null)).reason());
        handoff.recordCas("node", "key", "conditional", 1, null);
        handoff.recordSet("node", "key", record(3, "after-cas"), null);
        handoff.recordDelete("node", "key");
        handoff.recordSet("node", "key", record(4, "after-delete"), null);
        handoff.recordSet("node", "legacy", "a", null);
        handoff.recordSet("node", "legacy", "b", null);
        assertEquals(7, handoff.pendingFor("node"));
        RecordingNode target = new RecordingNode();
        handoff.replay("node", target);
        assertEquals(List.of("set:key", "cas:key", "set:key", "delete:key", "set:key", "set:legacy", "set:legacy"),
                target.operations);
        assertEquals(record(4, "after-delete"), target.values.get("key"));
        assertEquals("b", target.values.get("legacy"));
    }

    @Test
    void largerCoalescedValueCannotEvictPreviouslyAcceptedValue() {
        var handoff = new HintedHandoffService(null,
                limits(1, 1, 1_500, 1_500, 1, Duration.ofHours(1)));
        String original = record(1, "accepted");
        handoff.recordSet("node", "key", original, null);
        long bytes = handoff.snapshot().bytes();
        assertThrows(HandoffRejectedException.class,
                () -> handoff.recordSet("node", "key", record(2, "x".repeat(2_000)), null));
        assertEquals(bytes, handoff.snapshot().bytes());
        RecordingNode target = new RecordingNode();
        handoff.replay("node", target);
        assertEquals(original, target.values.get("key"));
    }

    @Test
    void maximumAgeStopsAdmissionWithoutDiscardingAcceptedVersionsOrResettingOnCoalesce() {
        AtomicLong clock = new AtomicLong();
        var handoff = new HintedHandoffService(null,
                limits(10, 10, 10_000, 10_000, 2, Duration.ofSeconds(1)), null, clock::get);
        handoff.recordSet("node", "key", record(1, "first"), null);
        clock.set(900);
        String accepted = record(2, "latest");
        handoff.recordSet("node", "key", accepted, null);
        clock.set(1_100);
        assertEquals("max-age", assertThrows(HandoffRejectedException.class,
                () -> handoff.recordSet("node", "key", record(3, "rejected"), null)).reason());
        assertEquals(1_100, handoff.snapshot().oldestAgeMillis());
        assertEquals(1, handoff.snapshot().hints());
        RecordingNode target = new RecordingNode();
        handoff.replay("node", target);
        assertEquals(accepted, target.values.get("key"));
        handoff.recordSet("node", "key", record(3, "now-accepted"), null);
        assertEquals(0, handoff.snapshot().oldestAgeMillis());
    }

    @Test
    void expiredLegacyHintsAreRemovedAndReplayUsesOnlyTheirRemainingTtl() {
        AtomicLong clock = new AtomicLong();
        MetricsRegistry metrics = new MetricsRegistry();
        var handoff = new HintedHandoffService(metrics, HintedHandoffService.Settings.defaults(), null, clock::get);
        handoff.recordSet("node", "live", "value", Duration.ofSeconds(1));
        handoff.recordCas("node", "expired", "value", 1, Duration.ofMillis(100));
        clock.set(400);
        RecordingNode target = new RecordingNode();
        handoff.replay("node", target);
        assertEquals(List.of("set:live"), target.operations);
        assertEquals(List.of(Duration.ofMillis(600)), target.ttls);
        assertEquals(1, metrics.counter("hinted_handoff_expired_total").get());
        assertEquals(0, handoff.snapshot().bytes());
        handoff.recordSet("node", "gone", "value", Duration.ofMillis(1));
        clock.incrementAndGet();
        assertEquals(0, handoff.pendingFor("node"));
        assertEquals(0, handoff.snapshot().nodes());
        assertEquals(2, metrics.counter("hinted_handoff_expired_total").get());
    }

    @Test
    void hugeLegacyTtlDoesNotWrapWhenMonotonicClockHasANegativeOrigin() {
        AtomicLong clock = new AtomicLong(-1_000);
        var handoff = new HintedHandoffService(null, HintedHandoffService.Settings.defaults(), null, clock::get);
        handoff.recordSet("node", "key", "value", Duration.ofSeconds(Long.MAX_VALUE));
        clock.set(-500);
        RecordingNode target = new RecordingNode();
        handoff.replay("node", target);
        assertEquals(1, target.ttls.size());
        assertTrue(target.ttls.getFirst().toMillis() > Duration.ofDays(365).toMillis());
        assertEquals(0, handoff.pendingFor("node"));
    }

    @Test
    void expiredVersionedPayloadAndTombstonesRemainReplayableAfterOutage() {
        AtomicLong clock = new AtomicLong();
        var handoff = new HintedHandoffService(null, HintedHandoffService.Settings.defaults(), null, clock::get);
        String expiredRecord = new ReplicaRecord(1, "writer", 1, "value").encode();
        String tombstone = new ReplicaRecord(2, "writer", 0, null).encode();
        handoff.recordSet("node", "expired", expiredRecord, Duration.ofMillis(1));
        handoff.recordSet("node", "deleted", tombstone, null);
        clock.set(Duration.ofDays(1).toMillis());
        assertEquals(2, handoff.pendingFor("node"));
        RecordingNode target = new RecordingNode();
        handoff.replay("node", target);
        assertEquals(expiredRecord, target.values.get("expired"));
        assertEquals(tombstone, target.values.get("deleted"));
        assertNull(ReplicaRecord.liveValue(target.values.get("expired")));
        assertNull(ReplicaRecord.liveValue(target.values.get("deleted")));
        assertTrue(target.ttls.stream().allMatch(ttl -> ttl == null));
    }

    @Test
    void failedVersionedCacheAdmissionIsRetriedUnlessTargetAlreadyHasSameOrNewerVersion() {
        MetricsRegistry metrics = new MetricsRegistry();
        var handoff = new HintedHandoffService(metrics);
        String desired = record(2, "desired");
        handoff.recordSet("node", "key", desired, null);
        RecordingNode target = new RecordingNode() {
            @Override public boolean apply(String key, String value, Duration ttl) { return false; }
        };
        handoff.replay("node", target);
        assertEquals(1, handoff.pendingFor("node"), "a cache admission refusal is not a superseding write");
        target.values.put("key", record(1, "older"));
        handoff.replay("node", target);
        assertEquals(1, handoff.pendingFor("node"));
        target.values.put("key", record(2, "conflicting"));
        handoff.replay("node", target);
        assertEquals(1, handoff.pendingFor("node"));
        target.values.put("key", record(3, "newer"));
        handoff.replay("node", target);
        assertEquals(0, handoff.pendingFor("node"));
        handoff.recordSet("node", "key", desired, null);
        target.values.put("key", desired);
        handoff.replay("node", target);
        assertEquals(0, handoff.pendingFor("node"));
        assertEquals(2, metrics.counter("hinted_handoff_obsolete_total").get());
        assertEquals(3, metrics.counter("hinted_handoff_failures_total").get());
    }

    @Test
    void inFlightHintKeepsItsBudgetAndCannotBeCoalescedOrRemovedDuringFailure() throws Exception {
        var handoff = new HintedHandoffService(null,
                limits(1, 1, 10_000, 10_000, 1, Duration.ofHours(1)));
        handoff.recordSet("node", "key", record(1, "accepted"), null);
        long bytes = handoff.snapshot().bytes();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        RecordingNode target = new RecordingNode() {
            @Override public boolean apply(String key, String value, Duration ttl) {
                entered.countDown();
                try { assertTrue(release.await(5, TimeUnit.SECONDS)); }
                catch (InterruptedException error) { Thread.currentThread().interrupt(); throw new RuntimeException(error); }
                throw new IllegalStateException("temporary failure");
            }
        };
        try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var replay = workers.submit(() -> handoff.replay("node", target));
            try {
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                assertEquals(1, handoff.snapshot().hints());
                assertEquals(bytes, handoff.snapshot().bytes());
                assertThrows(HandoffRejectedException.class,
                        () -> handoff.recordSet("node", "key", record(2, "later"), null));
                assertThrows(HandoffRejectedException.class, () -> handoff.recordDelete("other", "key"));
            } finally { release.countDown(); }
            replay.get(5, TimeUnit.SECONDS);
        }
        assertEquals(1, handoff.pendingFor("node"));
        assertEquals(bytes, handoff.snapshot().bytes());
        handoff.replay("node", new RecordingNode());
        assertEquals(new HintedHandoffService.Snapshot(0, 0, 0, 0), handoff.snapshot());
    }

    @Test
    void expirySkipsInFlightWorkButReleasesExpiredTailAndFinallyCleansNode() throws Exception {
        AtomicLong clock = new AtomicLong();
        MetricsRegistry metrics = new MetricsRegistry();
        var handoff = new HintedHandoffService(metrics, HintedHandoffService.Settings.defaults(), null, clock::get);
        handoff.recordSet("node", "head", "value", Duration.ofMillis(100));
        handoff.recordSet("node", "tail", "value", Duration.ofMillis(10));
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        RecordingNode target = new RecordingNode() {
            @Override public boolean apply(String key, String value, Duration ttl) {
                entered.countDown();
                try { assertTrue(release.await(5, TimeUnit.SECONDS)); }
                catch (InterruptedException error) { Thread.currentThread().interrupt(); throw new RuntimeException(error); }
                throw new IllegalStateException("temporary failure");
            }
        };
        try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var replay = workers.submit(() -> handoff.replay("node", target));
            try {
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                clock.set(200);
                assertEquals(1, handoff.snapshot().hints(), "the in-flight head must retain its budget");
                assertEquals(1, handoff.snapshot().nodes());
                assertEquals(1, metrics.counter("hinted_handoff_expired_total").get());
            } finally { release.countDown(); }
            replay.get(5, TimeUnit.SECONDS);
        }
        assertEquals(new HintedHandoffService.Snapshot(0, 0, 0, 0), handoff.snapshot());
        assertEquals(2, metrics.counter("hinted_handoff_expired_total").get());
    }

    @Test
    void concurrentAdmissionCannotOvershootBudgetAndAggregateGaugesMatchRetainedWork() throws Exception {
        AtomicLong clock = new AtomicLong();
        MetricsRegistry metrics = new MetricsRegistry();
        var registry = new SimpleMeterRegistry();
        try {
            var handoff = new HintedHandoffService(metrics,
                    limits(32, 32, 100_000, 100_000, 1, Duration.ofHours(1)), registry, clock::get);
            AtomicInteger accepted = new AtomicInteger();
            try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
                List<java.util.concurrent.Future<?>> futures = new ArrayList<>();
                for (int i = 0; i < 1_000; i++) {
                    String key = "key-" + i;
                    futures.add(workers.submit(() -> {
                        try { handoff.recordDelete("node", key); accepted.incrementAndGet(); }
                        catch (HandoffRejectedException expected) { }
                    }));
                }
                for (var future : futures) future.get(5, TimeUnit.SECONDS);
            }
            clock.set(2_000);
            assertEquals(32, accepted.get());
            assertEquals(32, registry.get("hinted_handoff_pending_hints").gauge().value());
            assertEquals(1, registry.get("hinted_handoff_pending_nodes").gauge().value());
            assertEquals(handoff.snapshot().bytes(), registry.get("hinted_handoff_pending_bytes").gauge().value());
            assertEquals(2, registry.get("hinted_handoff_oldest_age_seconds").gauge().value());
            assertEquals(968, metrics.counter("hinted_handoff_rejected_total").get());
            handoff.replay("node", new RecordingNode());
            assertEquals(0, registry.get("hinted_handoff_pending_hints").gauge().value());
            assertEquals(0, registry.get("hinted_handoff_pending_bytes").gauge().value());
            assertEquals(0, registry.get("hinted_handoff_pending_nodes").gauge().value());
        } finally {
            registry.close();
        }
    }

    private static String record(long revision, String value) {
        return new ReplicaRecord(revision, "writer", 0, value).encode();
    }

    private static class RecordingNode implements Node<String, String> {
        final Map<String, String> values = new HashMap<>();
        final List<String> operations = new ArrayList<>();
        final List<Duration> ttls = new ArrayList<>();
        @Override public boolean set(String key, String value, Duration ttl) {
            operations.add("set:" + key);
            ttls.add(ttl);
            values.put(key, value);
            return true;
        }
        @Override public String get(String key) { return values.get(key); }
        @Override public boolean delete(String key) {
            operations.add("delete:" + key);
            values.remove(key);
            return true;
        }
        @Override public boolean compareAndSwap(String key, String value, long expectedCas, Duration ttl) {
            operations.add("cas:" + key);
            ttls.add(ttl);
            values.put(key, value);
            return true;
        }
        @Override public void clear() { values.clear(); }
        @Override public String id() { return "node"; }
    }
}
