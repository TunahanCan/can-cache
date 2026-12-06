package com.cancache.agent.cluster;

import com.cancache.agent.codec.StringCodec;
import com.cancache.agent.core.CacheEngine;
import com.cancache.agent.core.StoredValueCodec;
import com.cancache.agent.metric.MetricsRegistry;
import com.cancache.agent.pubsub.Broker;
import io.vertx.core.Vertx;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AntiEntropyRepairerTest
{
    private Vertx vertx;
    private CacheEngine<String, String> engine;
    private MetricsRegistry metrics;
    private ConsistentHashRing<Node<String, String>> ring;
    private FakeNode local;
    private FakeNode replica1;
    private FakeNode replica2;
    private AntiEntropyRepairer repairer;

    @BeforeEach
    void setup()
    {
        vertx = Vertx.vertx();
        metrics = new MetricsRegistry();
        engine = CacheEngine.<String, String>builder(StringCodec.UTF8, StringCodec.UTF8)
                .segments(2)
                .maxCapacity(16)
                .cleanerPollMillis(100)
                .metrics(metrics)
                .broker(new NoopBroker())
                .vertx(vertx)
                .build();
        ring = new ConsistentHashRing<>(new ControlledHash(), 1);
        local = new FakeNode("leader");
        replica1 = new FakeNode("replica1");
        replica2 = new FakeNode("replica2");
        ring.addNode(local, bytes("leader"));
        ring.addNode(replica1, bytes("replica1"));
        ring.addNode(replica2, bytes("replica2"));
        repairer = new AntiEntropyRepairer(ring, local, engine, 3, metrics);
    }

    @AfterEach
    void cleanup()
    {
        if (engine != null) {
            engine.close();
        }
        if (vertx != null) {
            vertx.close().toCompletionStage().toCompletableFuture().join();
        }
    }

    @Test
    void shouldRepairMissingRemoteReplicasFromLocalSnapshot()
    {
        long expireAt = System.currentTimeMillis() + 5_000L;
        String encoded = encodedValue("local-value", 3, 11L, expireAt);
        engine.set("clientKey", encoded, Duration.ofMillis(5_000L));

        repairer.runOnce();

        assertAll(
                () -> assertEquals(encoded, replica1.storedValue()),
                () -> assertEquals(encoded, replica2.storedValue()),
                () -> assertNotNull(replica1.lastTtl()),
                () -> assertTrue(replica1.lastTtl().toMillis() > 0),
                () -> assertEquals(2L, metrics.counter("anti_entropy_repairs_total").get()),
                () -> assertEquals(1L, metrics.counter("anti_entropy_runs_total").get())
        );
    }

    @Test
    void shouldNotOverwriteDivergentRemoteReplica()
    {
        String localValue = encodedValue("local-value", 3, 11L, 0L);
        String divergentValue = encodedValue("remote-value", 3, 12L, 0L);
        engine.set("clientKey", localValue);
        replica1.preset(divergentValue);

        repairer.runOnce();

        assertAll(
                () -> assertEquals(divergentValue, replica1.storedValue()),
                () -> assertEquals(localValue, replica2.storedValue()),
                () -> assertEquals(1L, metrics.counter("anti_entropy_repairs_total").get()),
                () -> assertEquals(1L, metrics.counter("anti_entropy_conflicts_total").get())
        );
    }

    @Test
    void fixedPlacementDoesNotRepairAReplacementOutsideTheKeysReplicaSet()
    {
        var placement = new ConsistentHashRing<String>(new ControlledHash(), 1);
        for (String id : List.of("leader", "replica1", "replica2")) {
            placement.addNode(id, bytes(id));
        }
        var fixedRepair = new AntiEntropyRepairer(ring, local, engine, 2, metrics, 100, 0, placement);
        String value = encodedValue("value", 0, 1, 0);
        engine.set("clientKey", value);
        ring.removeNode(replica1, bytes("replica1"));

        fixedRepair.runOnce();
        assertNull(replica2.storedValue());

        ring.addNode(replica1, bytes("replica1"));
        fixedRepair.runOnce();
        assertEquals(value, replica1.storedValue());
        assertNull(replica2.storedValue());
    }

    @Test
    void shouldPropagateVersionedTombstonesOverOlderLiveValues()
    {
        String live = new ReplicaRecord(10, "node-a", 0, "old").encode();
        String tombstone = new ReplicaRecord(20, "node-a", 0, null).encode();
        engine.set("clientKey", tombstone);
        replica1.preset(live);

        repairer.runOnce();

        assertAll(
                () -> assertEquals(tombstone, replica1.storedValue()),
                () -> assertEquals(tombstone, replica2.storedValue()),
                () -> assertNull(ReplicaRecord.liveValue(replica1.storedValue())),
                () -> assertEquals(2L, metrics.counter("anti_entropy_repairs_total").get())
        );
    }

    @Test
    void shouldKeepNewerRemoteVersionsWhenTheLocalSnapshotIsStale()
    {
        String stale = new ReplicaRecord(10, "node-a", 0, "old").encode();
        String current = new ReplicaRecord(20, "node-b", 0, "new").encode();
        String tombstone = new ReplicaRecord(30, "node-b", 0, null).encode();
        engine.set("clientKey", stale);
        replica1.preset(current);
        replica2.preset(tombstone);

        repairer.runOnce();

        assertAll(
                () -> assertEquals(current, replica1.storedValue()),
                () -> assertEquals(tombstone, replica2.storedValue()),
                () -> assertEquals(0L, metrics.counter("anti_entropy_repairs_total").get())
        );
    }

    @Test
    void shouldCompareTheObservedLegacyValueBeforeRepairingAnExpiredReplica()
    {
        String source = encodedValue("source", 0, 10, 0);
        String expired = encodedValue("expired", 0, 9, System.currentTimeMillis() - 1_000);
        String concurrent = encodedValue("concurrent-write", 0, 11, 0);
        engine.set("clientKey", source);
        replica1.preset(expired);
        // Force a writer to win after the repair reads the expired value.
        replica1.beforeCompareAndSet = () -> replica1.preset(concurrent);

        repairer.runOnce();

        assertAll(
                () -> assertEquals(expired, replica1.lastExpected),
                () -> assertEquals(concurrent, replica1.storedValue()),
                () -> assertEquals(source, replica2.storedValue()),
                () -> assertEquals(1L, metrics.counter("anti_entropy_repairs_total").get())
        );
    }

    @Test
    void shouldFinishEveryKeyAndReplicaWhenHealthyChecksExhaustTheBudget()
    {
        List<String> keys = populateKeys();
        String healthyKey = keys.getFirst();
        String healthyValue = encodedValue("value-" + healthyKey, 0, 11L, 0L);
        replica1.set(healthyKey, healthyValue, null);
        replica2.set(healthyKey, healthyValue, null);
        repairer = new AntiEntropyRepairer(ring, local, engine, 3, metrics, 1, 0);

        for (int run = 0; run < keys.size() * 2; run++) {
            int previousChecks = replica1.getCalls + replica2.getCalls;
            repairer.runOnce();
            assertEquals(previousChecks + 1, replica1.getCalls + replica2.getCalls);
        }

        for (String key : keys) {
            assertEquals(engine.get(key), replica1.values.get(key));
            assertEquals(engine.get(key), replica2.values.get(key));
        }

        // Completing a sweep must allow the same keys to be checked again later.
        replica2.delete(healthyKey);
        for (int run = 0; run < keys.size() * 2; run++) {
            repairer.runOnce();
        }
        assertEquals(engine.get(healthyKey), replica2.values.get(healthyKey));
    }

    @Test
    void shouldPaceEveryFastReplicaCheckAndFinishTheSweepInOneRun()
    {
        for (int i = 0; i < 8; i++) {
            engine.set("paced-" + i, encodedValue("value-" + i, 0, 11L, 0L));
        }
        AtomicLong nanoTime = new AtomicLong();
        List<Long> checkTimes = new ArrayList<>();
        replica1.beforeGet = () -> checkTimes.add(nanoTime.get());
        replica2.beforeGet = () -> checkTimes.add(nanoTime.get());
        repairer = new AntiEntropyRepairer(ring, local, engine, 3, metrics, 100, 1,
                nanoTime::get, nanos -> nanoTime.addAndGet(nanos));

        repairer.runOnce();

        assertEquals(16, replica1.getCalls + replica2.getCalls);
        assertEquals(8, replica1.values.size());
        assertEquals(8, replica2.values.size());
        assertEquals(16, metrics.counter("anti_entropy_repairs_total").get());
        for (int i = 0; i < 16; i++) {
            assertEquals(TimeUnit.SECONDS.toNanos(i), checkTimes.get(i));
        }

        // Healthy checks also consume the rate, including across scheduled runs.
        repairer.runOnce();
        assertEquals(32, checkTimes.size());
        assertEquals(TimeUnit.SECONDS.toNanos(16), checkTimes.get(16));
        assertEquals(TimeUnit.SECONDS.toNanos(31), checkTimes.getLast());
        assertEquals(16, metrics.counter("anti_entropy_repairs_total").get());
    }

    @Test
    void shouldPreserveTheWorkBudgetWhilePacingAndResumeUnfinishedReplicas()
    {
        List<String> keys = populateKeys();
        AtomicLong nanoTime = new AtomicLong();
        repairer = new AntiEntropyRepairer(ring, local, engine, 3, metrics, 3, 2,
                nanoTime::get, nanos -> nanoTime.addAndGet(nanos));

        repairer.runOnce();
        assertEquals(3, replica1.getCalls + replica2.getCalls);
        assertEquals(TimeUnit.SECONDS.toNanos(1), nanoTime.get());
        repairer.runOnce();
        assertEquals(6, replica1.getCalls + replica2.getCalls);
        assertEquals(TimeUnit.MILLISECONDS.toNanos(2_500), nanoTime.get());
        for (String key : keys) {
            assertEquals(engine.get(key), replica1.values.get(key));
            assertEquals(engine.get(key), replica2.values.get(key));
        }
    }

    @Test
    void shutdownInterruptionStopsPacingAndPreservesTheUnfinishedPosition() throws Exception
    {
        List<String> keys = populateKeys();
        AtomicLong nanoTime = new AtomicLong();
        AtomicBoolean interruptFirstWait = new AtomicBoolean(true);
        AtomicBoolean preservedInterrupt = new AtomicBoolean();
        repairer = new AntiEntropyRepairer(ring, local, engine, 3, metrics, 100, 1,
                nanoTime::get, nanos -> {
                    if (interruptFirstWait.getAndSet(false)) throw new InterruptedException("shutdown");
                    nanoTime.addAndGet(nanos);
                });
        Thread worker = Thread.startVirtualThread(() -> {
            repairer.runOnce();
            preservedInterrupt.set(Thread.currentThread().isInterrupted());
        });
        worker.join(1_000);
        assertFalse(worker.isAlive());
        assertTrue(preservedInterrupt.get());
        assertEquals(1, replica1.getCalls + replica2.getCalls);

        repairer.runOnce();
        assertEquals(6, replica1.getCalls + replica2.getCalls,
                "the first completed replica must not be checked again before finishing the sweep");
        for (String key : keys) {
            assertEquals(engine.get(key), replica1.values.get(key));
            assertEquals(engine.get(key), replica2.values.get(key));
        }
    }

    @Test
    void eventLoopCallersAreRejectedBeforeRepairCanBlock() throws Exception
    {
        populateKeys();
        CompletableFuture<Throwable> result = new CompletableFuture<>();
        vertx.runOnContext(ignored -> {
            try {
                repairer.runOnce();
                result.complete(null);
            } catch (Throwable failure) {
                result.complete(failure);
            }
        });
        assertInstanceOf(IllegalStateException.class, result.get(1, TimeUnit.SECONDS));
        assertEquals(0, replica1.getCalls + replica2.getCalls);
    }

    @Test
    void shouldRefreshDeferredValuesAndDiscardDeletedKeys()
    {
        List<String> keys = populateKeys();
        repairer = new AntiEntropyRepairer(ring, local, engine, 3, metrics, 2, 0);
        repairer.runOnce();
        assertEquals(1, replica1.values.size());

        List<String> deferred = keys.stream().filter(key -> !replica1.values.containsKey(key)).toList();
        String updatedKey = deferred.getFirst();
        String deletedKey = deferred.getLast();
        String updatedValue = encodedValue("updated", 0, 42L, 0L);
        engine.set(updatedKey, updatedValue);
        engine.delete(deletedKey);

        repairer.runOnce();

        assertAll(
                () -> assertEquals(updatedValue, replica1.values.get(updatedKey)),
                () -> assertEquals(updatedValue, replica2.values.get(updatedKey)),
                () -> assertNull(replica1.values.get(deletedKey)),
                () -> assertNull(replica2.values.get(deletedKey)),
                () -> assertEquals(4, replica1.getCalls + replica2.getCalls)
        );
    }

    private List<String> populateKeys()
    {
        for (String key : List.of("key-a", "key-b", "key-c")) {
            engine.set(key, encodedValue("value-" + key, 0, 11L, 0L));
        }
        List<String> keys = new ArrayList<>();
        engine.forEachEntry((key, value, expireAt) -> keys.add(key));
        return keys;
    }

    private static byte[] bytes(String value)
    {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static String encodedValue(String value, int flags, long cas, long expireAt)
    {
        return StoredValueCodec.encode(new StoredValueCodec.StoredValue(
                value.getBytes(StandardCharsets.UTF_8), flags, cas, expireAt));
    }

    private static final class ControlledHash implements HashFn
    {
        @Override
        public int hash(byte[] keyBytes)
        {
            String text = new String(keyBytes, StandardCharsets.UTF_8);
            int vnode = 0;
            int idx = text.indexOf('#');
            if (idx >= 0) {
                vnode = Integer.parseInt(text.substring(idx + 1));
                text = text.substring(0, idx);
            }
            return switch (text) {
                case "leader" -> 100 + vnode;
                case "replica1" -> 200 + vnode;
                case "replica2" -> 300 + vnode;
                case "clientKey" -> 50;
                default -> text.hashCode();
            };
        }
    }

    private static final class FakeNode implements Node<String, String>
    {
        private final String id;
        private final Map<String, String> values = new HashMap<>();
        private Duration lastTtl;
        private int getCalls;
        private Runnable beforeCompareAndSet;
        private Runnable beforeGet;
        private String lastExpected;

        private FakeNode(String id)
        {
            this.id = id;
        }

        void preset(String value)
        {
            values.put("clientKey", value);
        }

        String storedValue()
        {
            return values.get("clientKey");
        }

        Duration lastTtl()
        {
            return lastTtl;
        }

        @Override
        public boolean set(String key, String value, Duration ttl)
        {
            values.put(key, value);
            lastTtl = ttl;
            return true;
        }

        @Override
        public String get(String key)
        {
            if (beforeGet != null) beforeGet.run();
            getCalls++;
            return values.get(key);
        }

        @Override
        public boolean delete(String key)
        {
            values.remove(key);
            return true;
        }

        @Override
        public boolean compareAndSwap(String key, String value, long expectedCas, Duration ttl)
        {
            return false;
        }

        @Override
        public synchronized boolean compareAndSet(String key, String expected, String value, Duration ttl) {
            lastExpected = expected;
            Runnable action = beforeCompareAndSet;
            beforeCompareAndSet = null;
            if (action != null) action.run();
            if (!java.util.Objects.equals(values.get(key), expected)) return false;
            return set(key, value, ttl);
        }

        @Override
        public void clear()
        {
            values.clear();
        }

        @Override
        public String id()
        {
            return id;
        }
    }

    private static final class NoopBroker extends Broker
    {
        @Override
        public void publish(String topic, byte[] payload)
        {
        }

        @Override
        public void close()
        {
        }
    }
}
