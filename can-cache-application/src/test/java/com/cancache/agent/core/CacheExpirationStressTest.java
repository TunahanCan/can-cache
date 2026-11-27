package com.cancache.agent.core;

import com.cancache.agent.codec.StringCodec;
import com.cancache.agent.constants.NodeProtocol;
import io.vertx.core.Vertx;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class CacheExpirationStressTest {
    private static final Duration LONG_TTL = Duration.ofDays(365);
    private Vertx vertx;
    private CacheEngine<String, String> engine;

    @BeforeEach
    void setup() {
        vertx = Vertx.vertx();
        engine = CacheEngine.builder(StringCodec.UTF8, StringCodec.UTF8)
                .segments(4).maxCapacity(64).cleanerPollMillis(1).vertx(vertx).build();
    }

    @AfterEach
    void cleanup() throws Exception {
        if (engine != null) engine.close();
        if (vertx != null) vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    @Test
    void longTtlOverwriteAndDeleteChurnCannotGrowExpiryMetadata() {
        for (int i = 0; i < 30_000; i++) {
            assertTrue(engine.set("hot", "value", LONG_TTL));
            assertEquals(1, engine.expirationEntryCount());
            assertTrue(engine.setIf("hot", "updated", LONG_TTL, "value"::equals));
            assertEquals(1, engine.expirationEntryCount());
            assertTrue(engine.delete("hot"));
            assertEquals(0, engine.expirationEntryCount());
        }
    }

    @Test
    void casTtlRefreshAndReplayReplaceTheExistingDeadline() {
        assertTrue(engine.set("cas", encoded(0), LONG_TTL));
        for (int i = 1; i <= 10_000; i++) {
            Duration ttl = i % 16 == 0 ? Duration.ZERO : LONG_TTL;
            assertTrue(engine.compareAndSwap("cas", encoded(i), i - 1, ttl));
            assertEquals(ttl.isZero() ? 0 : 1, engine.expirationEntryCount());
        }
        assertTrue(engine.compareAndSwap("cas", encoded(10_001), 10_000, null));
        assertEquals(0, engine.expirationEntryCount(), "a null CAS TTL preserves the previous no-expiry state");
        engine.clear();

        for (int i = 0; i < 10_000; i++) {
            engine.replay(new byte[]{NodeProtocol.CMD_SET}, bytes("replayed"), bytes("value"), Long.MAX_VALUE - i);
            assertEquals(1, engine.expirationEntryCount());
        }
        engine.replay(new byte[]{NodeProtocol.CMD_DELETE}, bytes("replayed"), new byte[0], 0);
        assertEquals(0, engine.expirationEntryCount());
        engine.set("ttl", "value", LONG_TTL);
        engine.set("ttl", "permanent");
        assertEquals(0, engine.expirationEntryCount());
    }

    @Test
    void admissionRejectionAndCapacityEvictionDoNotRetainGhostDeadlines() {
        try (var tiny = CacheEngine.builder(StringCodec.UTF8, StringCodec.UTF8)
                .segments(1).maxCapacity(1).evictionPolicy(EvictionPolicyType.TINY_LFU)
                .vertx(vertx).build()) {
            assertTrue(tiny.set("hot", "value", LONG_TTL));
            for (int i = 0; i < 100; i++) tiny.get("hot");
            assertFalse(tiny.set("cold", "value", LONG_TTL));
            assertEquals(1, tiny.expirationEntryCount());
            tiny.delete("hot");
            assertEquals(0, tiny.expirationEntryCount());
        }
        for (int i = 0; i < 10_000; i++) {
            engine.set("eviction-" + i, "value", LONG_TTL);
            assertTrue(engine.expirationEntryCount() <= 64);
        }
        assertEquals(engine.size(), engine.expirationEntryCount());
        engine.clear();
        assertEquals(0, engine.expirationEntryCount());
    }

    @Test
    void concurrentWritesCasClearDeleteAndExpiryKeepTheIndexBounded() throws Exception {
        CountDownLatch start = new CountDownLatch(1);
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> tasks = new ArrayList<>();
            for (int worker = 0; worker < 6; worker++) {
                int seed = worker;
                tasks.add(executor.submit(() -> {
                    start.await();
                    Random random = new Random(seed);
                    for (int i = 0; i < 5_000; i++) {
                        String key = "shared-" + random.nextInt(32);
                        Duration ttl = random.nextBoolean() ? LONG_TTL : Duration.ofMillis(1);
                        switch (random.nextInt(6)) {
                            case 0 -> engine.set(key, encoded(0), ttl);
                            case 1 -> engine.setIf(key, encoded(0), ttl, ignored -> true);
                            case 2 -> engine.delete(key);
                            case 3 -> engine.compareAndSwap(key, encoded(0), 0, ttl);
                            case 4 -> {
                                if (i % 127 == 0) engine.clear();
                                else engine.get(key);
                            }
                            case 5 -> engine.replay(new byte[]{NodeProtocol.CMD_SET}, bytes(key),
                                    bytes(encoded(0)), Long.MAX_VALUE);
                        }
                        assertTrue(engine.expirationEntryCount() <= 64);
                    }
                    return null;
                }));
            }
            start.countDown();
            for (Future<?> task : tasks) task.get(15, TimeUnit.SECONDS);
        }

        engine.clear();
        for (int i = 0; i < 16; i++) engine.set("survivor-" + i, "new", LONG_TTL);
        CountDownLatch cleanerRan = new CountDownLatch(1);
        try (var ignored = engine.onRemoval(key -> {
            if (key.equals("expiry-probe")) cleanerRan.countDown();
        })) {
            engine.set("expiry-probe", "short", Duration.ofMillis(1));
            assertTrue(cleanerRan.await(5, TimeUnit.SECONDS), "background cleaner must still make progress");
        }
        assertEquals(16, engine.expirationEntryCount());
        assertEquals(16, engine.size());
        for (int i = 0; i < 16; i++) assertEquals("new", engine.get("survivor-" + i));
    }

    private static String encoded(long cas) {
        return StoredValueCodec.encode(new StoredValueCodec.StoredValue(bytes("value"), 0, cas, 0));
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }
}
