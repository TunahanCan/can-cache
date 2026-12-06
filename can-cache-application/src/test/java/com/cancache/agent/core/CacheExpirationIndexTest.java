package com.cancache.agent.core;

import com.cancache.agent.core.model.CacheValue;
import com.cancache.agent.core.model.CasDecision;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class CacheExpirationIndexTest {
    @Test
    void largeIndexRemainsOrderedAfterExpiringMostKeysAndGrowingAgain() {
        List<Integer> removed = new ArrayList<>();
        CacheSegment<Integer> segment = new CacheSegment<>(8_192, new LruEvictionPolicy<>(), (key, reason) -> removed.add(key));
        for (int key = 0; key < 4_096; key++) segment.put(key, value(key + 1));
        assertEquals(4_090, segment.expireEntries(4_090));
        assertEquals(6, segment.expirationEntryCount());

        for (int key = 0; key < 1_024; key++) segment.put(key, value(5_000 + key));
        assertEquals(6, segment.expireEntries(4_096));
        assertEquals(1_024, segment.expirationEntryCount());
        for (int key = 0; key < 4_096; key++) assertEquals(key, removed.get(key));
        assertEquals(1_024, segment.expireEntries(Long.MAX_VALUE));
        assertEquals(0, segment.expirationEntryCount());
        assertEquals(0, segment.size());
        for (int key = 0; key < 1_024; key++) assertEquals(key, removed.get(4_096 + key));
    }

    @Test
    void repeatedDeadlineChangesKeepOnlyOneEntryAndNeverExpireTheReplacement() {
        CacheSegment<String> segment = new CacheSegment<>(8, new LruEvictionPolicy<>(), null);
        for (int i = 0; i < 100_000; i++) {
            long deadline = i % 2 == 0 ? 1_000 : 10_000;
            assertTrue(segment.put("hot", value(deadline)));
            assertEquals(1, segment.expirationEntryCount());
        }
        assertEquals(0, segment.expireEntries(1_000));
        assertEquals(10_000, segment.get("hot").expireAtMillis());
        assertEquals(1, segment.expireEntries(10_000));
        assertEquals(0, segment.expirationEntryCount());
    }

    @Test
    void deletionEvictionReplayAndClearRemoveTheirDeadlinesImmediately() {
        List<String> removed = new ArrayList<>();
        CacheSegment<String> segment = new CacheSegment<>(2, new LruEvictionPolicy<>(), (key, reason) -> removed.add(key));
        segment.put("a", value(100));
        segment.put("b", value(200));
        segment.put("c", value(300));
        assertEquals(List.of("a"), removed);
        assertEquals(2, segment.expirationEntryCount());
        assertEquals(0, segment.expireEntries(150));

        segment.putForce("d", value(400));
        assertEquals(List.of("a", "b"), removed);
        assertEquals(0, segment.expireEntries(250));
        segment.remove("c");
        assertEquals(1, segment.expirationEntryCount());

        segment.clear();
        assertEquals(0, segment.expirationEntryCount());
        segment.put("e", value(500));
        assertEquals(0, segment.expireEntries(450));
        assertEquals(1, segment.expireEntries(500));
        assertEquals(List.of("a", "b", "c", "e"), removed,
                "clear retains its existing silent removal semantics");
    }

    @Test
    void failedConditionsKeepTheDeadlineAndRemovingTtlRemovesItsIndex() {
        CacheSegment<String> segment = new CacheSegment<>(2, new LruEvictionPolicy<>(), null);
        segment.put("key", value(100));
        assertFalse(segment.putIf("key", value(10), ignored -> false));
        assertFalse(segment.compareAndSwap("key", ignored -> CasDecision.fail()).success());
        assertEquals(0, segment.expireEntries(99));
        assertEquals(1, segment.expirationEntryCount());

        assertTrue(segment.compareAndSwap("key", ignored -> CasDecision.success(value(0))).success());
        assertEquals(0, segment.expirationEntryCount());
        assertEquals(0, segment.expireEntries(Long.MAX_VALUE));
        assertNotNull(segment.get("key"));

        assertTrue(segment.putIf("key", value(200), ignored -> true));
        assertEquals(1, segment.expireEntries(200));
        assertEquals(0, segment.expirationEntryCount());
    }

    @Test
    void removalListenerCanReinsertTheSameKeyWithoutItsOldDeadlineSurviving() {
        AtomicReference<CacheSegment<String>> reference = new AtomicReference<>();
        AtomicBoolean reinsert = new AtomicBoolean(true);
        CacheSegment<String> segment = new CacheSegment<>(2, new LruEvictionPolicy<>(), (key, reason) -> {
            if (reinsert.getAndSet(false)) reference.get().put(key, value(200));
        });
        reference.set(segment);
        segment.put("key", value(100));

        assertEquals(1, segment.expireEntries(100));
        assertEquals(200, segment.get("key").expireAtMillis());
        assertEquals(1, segment.expirationEntryCount());
        assertEquals(0, segment.expireEntries(150));
        assertEquals(1, segment.expireEntries(200));
        assertEquals(0, segment.expirationEntryCount());
    }

    @Test
    void mixedUpdatesMatchAReferenceModelAcrossDeadlineReorderingAndClockRollback() {
        CacheSegment<Integer> segment = new CacheSegment<>(128, new LruEvictionPolicy<>(), null);
        Map<Integer, Long> expected = new HashMap<>();
        Random random = new Random(0xCA_C4E);
        long now = 100;
        for (int operation = 0; operation < 30_000; operation++) {
            int key = random.nextInt(128);
            long deadline = random.nextInt(8) == 0 ? 0 : 1 + random.nextInt(500);
            switch (random.nextInt(7)) {
                case 0, 1 -> {
                    segment.put(key, value(deadline));
                    expected.put(key, deadline);
                }
                case 2 -> {
                    segment.remove(key);
                    expected.remove(key);
                }
                case 3 -> {
                    segment.putIf(key, value(deadline), previous -> previous == null);
                    expected.putIfAbsent(key, deadline);
                }
                case 4 -> {
                    segment.compareAndSwap(key, previous -> previous == null
                            ? CasDecision.fail() : CasDecision.success(value(deadline)));
                    expected.computeIfPresent(key, (ignored, previous) -> deadline);
                }
                case 5 -> {
                    now = Math.max(0, now + random.nextInt(41) - 20);
                    long sweepTime = now;
                    long expired = expected.values().stream().filter(time -> time > 0 && time <= sweepTime).count();
                    expected.entrySet().removeIf(entry -> entry.getValue() > 0 && entry.getValue() <= sweepTime);
                    assertEquals(expired, segment.expireEntries(now));
                }
                case 6 -> {
                    if (operation % 257 == 0) {
                        segment.clear();
                        expected.clear();
                    } else {
                        segment.putForce(key, value(deadline));
                        expected.put(key, deadline);
                    }
                }
            }
            assertEquals(expected.size(), segment.size());
            assertEquals(expected.values().stream().filter(time -> time > 0).count(),
                    segment.expirationEntryCount());
            if (operation % 100 == 0) {
                Map<Integer, Long> actual = new HashMap<>();
                segment.forEach((currentKey, currentValue) -> actual.put(currentKey, currentValue.expireAtMillis()));
                assertEquals(expected, actual);
            }
        }
    }

    private static CacheValue value(long deadline) {
        return new CacheValue("value".getBytes(StandardCharsets.UTF_8), deadline);
    }
}
