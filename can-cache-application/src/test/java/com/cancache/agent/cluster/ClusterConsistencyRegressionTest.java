package com.cancache.agent.cluster;

import com.cancache.agent.codec.StringCodec;
import com.cancache.agent.core.CacheEngine;
import com.cancache.agent.metric.MetricsRegistry;
import com.cancache.agent.pubsub.Broker;
import io.vertx.core.Vertx;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ClusterConsistencyRegressionTest
{
    private static final String KEY = "clientKey";

    private final List<ClusterClient> clients = new ArrayList<>();
    private Vertx vertx;
    private List<EngineNode> nodes;
    private EngineNode leader;
    private EngineNode replica1;
    private EngineNode replica2;
    private ConsistentHashRing<Node<String, String>> ring;
    private HintedHandoffService handoff;
    private ClusterClient client;

    @BeforeEach
    void setup()
    {
        vertx = Vertx.vertx();
        leader = new EngineNode("leader", vertx);
        replica1 = new EngineNode("replica1", vertx);
        replica2 = new EngineNode("replica2", vertx);
        nodes = List.of(leader, replica1, replica2);
        ring = new ConsistentHashRing<>(new FixedPrimaryHash(), 1);
        nodes.forEach(node -> ring.addNode(node, node.id().getBytes(StandardCharsets.UTF_8)));
        handoff = new HintedHandoffService(new MetricsRegistry(), HintedHandoffService.Settings.defaults(),
                null, leader.engine.flushState());
        client = newClient(ReadRepairMode.FAST, false);
        assertEquals(leader, ring.getReplicas(KEY.getBytes(StandardCharsets.UTF_8), 3).getFirst());
    }

    @AfterEach
    void cleanup() throws Exception
    {
        clients.forEach(ClusterClient::close);
        if (nodes != null) nodes.forEach(node -> node.engine.close());
        if (vertx != null) vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    @Test
    void flushRejectsPendingHandoffAndAnAlreadyCapturedRepair() {
        replica2.failNextApply();
        assertTrue(client.set(KEY, "old", null));
        String captured = leader.get(KEY);
        assertEquals(1, handoff.pendingFor(replica2.id()));

        client.clear();

        handoff.replay(replica2.id(), replica2);
        assertEquals(0, handoff.pendingFor(replica2.id()));
        assertFalse(replica2.apply(KEY, captured, null));
        assertNull(client.get(KEY));
        assertReplicasContain(null);

        assertTrue(client.set(KEY, "fresh", null));
        assertFalse(replica2.apply(KEY, captured, null));
        assertReplicasContain("fresh");
    }

    @Test
    void strictPlacementRetainsQuorumAndPrimaryAfterMembershipLoss() {
        var placement = new ConsistentHashRing<String>(new FixedPrimaryHash(), 1);
        nodes.forEach(node -> placement.addNode(node.id(), node.id().getBytes(StandardCharsets.UTF_8)));
        var settings = new ClusterClient.ReadRepairSettings(
                true, ReadRepairMode.QUORUM, false, QuorumPolicy.STRICT, 1, 16, 0);
        try (var strict = new ClusterClient(ring, 3, StringCodec.UTF8, handoff, null, settings, placement)) {
            assertTrue(strict.set(KEY, "old", null));
            ring.removeNode(leader, leader.id().getBytes(StandardCharsets.UTF_8));
            assertThrows(IllegalStateException.class, () -> strict.add("new-key", "new", null));
            assertNull(replica1.get("new-key"));
            assertNull(replica2.get("new-key"));

            ring.removeNode(replica1, replica1.id().getBytes(StandardCharsets.UTF_8));
            assertFalse(strict.set(KEY, "new", null));
            assertNull(strict.get(KEY));
            assertEquals("old", ReplicaRecord.liveValue(replica2.get(KEY)));
        }
    }

    @Test
    void addDoesNotTreatFailedPrimaryRepairAsAnAbsentKey() {
        leader.failNextApply();
        assertTrue(client.set(KEY, "existing", null));
        assertNull(leader.get(KEY));
        leader.failNextApply();

        assertFalse(client.add(KEY, "replacement", null));
        assertNull(leader.get(KEY));
        assertEquals("existing", ReplicaRecord.liveValue(replica1.get(KEY)));
        assertEquals("existing", ReplicaRecord.liveValue(replica2.get(KEY)));
    }

    @Test
    void delayedSetHintMustNotOverwriteANewerSuccessfulWrite()
    {
        leader.failNextApply();
        assertTrue(client.set(KEY, "v1", null));
        assertEquals(1, handoff.pendingFor(leader.id()));
        assertNull(leader.get(KEY));

        assertTrue(client.set(KEY, "v2", null));
        String latest = leader.get(KEY);
        handoff.replay(leader.id(), leader);

        assertEquals(0, handoff.pendingFor(leader.id()));
        assertEquals(latest, leader.get(KEY));
        assertReplicasContain("v2");
        assertEquals("v2", client.get(KEY));
    }

    @Test
    void fastReadMustRespectAQuorumDeleteWhileTheLeaderStillHasTheOldValue()
    {
        assertTrue(client.set(KEY, "old", null));
        leader.failNextApply();

        assertTrue(client.delete(KEY));
        assertEquals("old", ReplicaRecord.liveValue(leader.get(KEY)));
        assertEquals(1, handoff.pendingFor(leader.id()));
        assertNull(client.get(KEY));

        handoff.replay(leader.id(), leader);

        assertEquals(0, handoff.pendingFor(leader.id()));
        assertNull(client.get(KEY));
        assertReplicasContain(null);
        for (EngineNode node : nodes) {
            ReplicaRecord record = ReplicaRecord.decode(node.get(KEY));
            assertNotNull(record, "deletion must remain distinguishable from a missing replica");
            assertNull(record.value());
        }
    }

    @Test
    void delayedVersionedQuorumRepairMustNotOverwriteANewerWrite() throws Exception
    {
        assertDelayedRepairPreservesMutation(true, false);
    }

    @Test
    void delayedLegacyQuorumRepairMustNotOverwriteANewerWrite() throws Exception
    {
        assertDelayedRepairPreservesMutation(false, false);
    }

    @Test
    void delayedVersionedQuorumRepairMustNotResurrectADeletedValue() throws Exception
    {
        assertDelayedRepairPreservesMutation(true, true);
    }

    @Test
    void delayedLegacyQuorumRepairMustNotResurrectADeletedValue() throws Exception
    {
        assertDelayedRepairPreservesMutation(false, true);
    }

    private void assertDelayedRepairPreservesMutation(boolean versioned, boolean delete) throws Exception
    {
        if (versioned) {
            assertTrue(client.set(KEY, "old", null));
            assertTrue(replica2.delete(KEY));
        } else {
            assertTrue(leader.set(KEY, "old", null));
            assertTrue(replica1.set(KEY, "old", null));
        }
        assertNull(replica2.get(KEY));
        ClusterClient reader = newClient(ReadRepairMode.QUORUM, true);

        try (RepairExecutorGate gate = new RepairExecutorGate(reader)) {
            assertEquals("old", reader.get(KEY));
            assertNull(replica2.get(KEY), "the repair must still be queued before the mutation");

            if (delete) assertTrue(client.delete(KEY));
            else assertTrue(client.set(KEY, "new", null));
            List<String> recordsAfterMutation = nodes.stream().map(node -> node.get(KEY)).toList();

            gate.releaseAndDrain();

            assertEquals(recordsAfterMutation, nodes.stream().map(node -> node.get(KEY)).toList());
            assertReplicasContain(delete ? null : "new");
            assertEquals(delete ? null : "new", client.get(KEY));
        }
    }

    @Test
    void concurrentAddThroughDifferentClientsMustHaveExactlyOneWinner() throws Exception
    {
        ClusterClient otherClient = newClient(ReadRepairMode.FAST, false);
        leader.compareAndSetBarrier = new CyclicBarrier(2);
        try (ExecutorService requests = Executors.newVirtualThreadPerTaskExecutor()) {
            var first = requests.submit(() -> client.add(KEY, "first", null));
            var second = requests.submit(() -> otherClient.add(KEY, "second", null));
            boolean firstWon = first.get(5, TimeUnit.SECONDS);
            boolean secondWon = second.get(5, TimeUnit.SECONDS);

            assertEquals(1, (firstWon ? 1 : 0) + (secondWon ? 1 : 0));
            String winner = firstWon ? "first" : "second";
            assertReplicasContain(winner);
            assertEquals(winner, client.get(KEY));
            assertEquals(winner, otherClient.get(KEY));
        } finally {
            leader.compareAndSetBarrier = null;
        }
    }

    @Test
    void delayedDeleteHintMustNotDeleteAValueWrittenAfterTheDelete()
    {
        assertTrue(client.set(KEY, "old", null));
        leader.failNextApply();
        assertTrue(client.delete(KEY));
        assertEquals(1, handoff.pendingFor(leader.id()));

        assertTrue(client.set(KEY, "new", null));
        String latest = leader.get(KEY);
        handoff.replay(leader.id(), leader);

        assertEquals(0, handoff.pendingFor(leader.id()));
        assertEquals(latest, leader.get(KEY));
        assertReplicasContain("new");
    }

    @Test
    void replayMustPreserveTheOriginalExpiryInsteadOfStartingTheTtlAgain()
    {
        leader.failNextApply();
        assertTrue(client.set(KEY, "temporary", Duration.ofSeconds(30)));
        String source = replica1.get(KEY);
        ReplicaRecord original = ReplicaRecord.decode(source);
        assertNotNull(original);
        assertTrue(original.expireAt() > 0);
        assertEquals(1, handoff.pendingFor(leader.id()));

        handoff.replay(leader.id(), leader);

        ReplicaRecord replayed = ReplicaRecord.decode(leader.get(KEY));
        assertEquals(source, leader.get(KEY));
        assertEquals(original.expireAt(), replayed.expireAt());
        assertEquals("temporary", replayed.liveValue(original.expireAt() - 1));
        assertNull(replayed.liveValue(original.expireAt()));
        assertEquals(0, handoff.pendingFor(leader.id()));
    }

    @Test
    void replayOfAnAlreadyExpiredRecordMustNotMakeItLiveAgain()
    {
        ReplicaRecord expired = new ReplicaRecord(1L, "expired-writer",
                System.currentTimeMillis() - 1L, "expired");
        handoff.recordSet(leader.id(), KEY, expired.encode(), null);

        handoff.replay(leader.id(), leader);

        assertEquals(expired.encode(), leader.get(KEY));
        assertNull(client.get(KEY));
        assertReplicasContain(null);
        assertEquals(0, handoff.pendingFor(leader.id()));
    }

    private ClusterClient newClient(ReadRepairMode mode, boolean async)
    {
        ClusterClient created = new ClusterClient(ring, 3, StringCodec.UTF8, handoff,
                new MetricsRegistry(), new ClusterClient.ReadRepairSettings(
                        true, mode, async, QuorumPolicy.STRICT, 1, 16, 0));
        clients.add(created);
        return created;
    }

    private void assertReplicasContain(String expected)
    {
        for (EngineNode node : nodes) {
            assertEquals(expected, ReplicaRecord.liveValue(node.get(KEY)), node.id());
        }
    }

    private static final class RepairExecutorGate implements AutoCloseable
    {
        private final ExecutorService executor;
        private final CountDownLatch release = new CountDownLatch(1);

        RepairExecutorGate(ClusterClient client) throws Exception
        {
            Field field = ClusterClient.class.getDeclaredField("repairExecutor");
            field.setAccessible(true);
            executor = (ExecutorService) field.get(client);
            CountDownLatch started = new CountDownLatch(1);
            executor.submit(() -> {
                started.countDown();
                try {
                    if (!release.await(5, TimeUnit.SECONDS)) {
                        throw new AssertionError("repair executor gate was not released");
                    }
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            });
            assertTrue(started.await(5, TimeUnit.SECONDS), "repair executor gate did not start");
        }

        void releaseAndDrain() throws Exception
        {
            release.countDown();
            executor.submit(() -> {}).get(5, TimeUnit.SECONDS);
        }

        @Override
        public void close() throws Exception
        {
            releaseAndDrain();
        }
    }

    private static final class EngineNode implements Node<String, String>
    {
        private final String id;
        private final CacheEngine<String, String> engine;
        private final AtomicBoolean failApply = new AtomicBoolean();
        private volatile CyclicBarrier compareAndSetBarrier;

        EngineNode(String id, Vertx vertx)
        {
            this.id = id;
            engine = CacheEngine.<String, String>builder(StringCodec.UTF8, StringCodec.UTF8)
                    .segments(2).maxCapacity(32).cleanerPollMillis(100)
                    .broker(new NoopBroker()).vertx(vertx).build();
        }

        void failNextApply()
        {
            failApply.set(true);
        }

        @Override
        public boolean apply(String key, String value, Duration ttl)
        {
            if (failApply.compareAndSet(true, false)) return false;
            return engine.setIf(key, value, ttl, current -> ReplicaRecord.mayApply(current, value));
        }

        @Override
        public boolean compareAndSet(String key, String expected, String value, Duration ttl)
        {
            CyclicBarrier barrier = compareAndSetBarrier;
            if (barrier != null) {
                try {
                    barrier.await(5, TimeUnit.SECONDS);
                } catch (Exception failure) {
                    throw new IllegalStateException("concurrent admission did not reach both clients", failure);
                }
            }
            return engine.setIf(key, value, ttl, current -> Objects.equals(current, expected));
        }

        @Override
        public boolean set(String key, String value, Duration ttl)
        {
            return engine.set(key, value, ttl);
        }

        @Override
        public String get(String key)
        {
            return engine.get(key);
        }

        @Override
        public boolean delete(String key)
        {
            return engine.delete(key);
        }

        @Override
        public boolean compareAndSwap(String key, String value, long expectedCas, Duration ttl)
        {
            return engine.compareAndSwap(key, value, expectedCas, ttl);
        }

        @Override
        public void clear()
        {
            engine.clear();
        }

        @Override
        public void installFlush(FlushState.Snapshot snapshot) {
            engine.flushState().merge(snapshot);
        }

        @Override
        public String id()
        {
            return id;
        }
    }

    private static final class FixedPrimaryHash implements HashFn
    {
        @Override
        public int hash(byte[] bytes)
        {
            String key = new String(bytes, StandardCharsets.UTF_8).split("#", 2)[0];
            return switch (key) {
                case "leader" -> 100;
                case "replica1" -> 200;
                case "replica2" -> 300;
                default -> 50;
            };
        }
    }

    private static final class NoopBroker extends Broker
    {
        @Override
        public void publish(String topic, byte[] payload) {}

        @Override
        public void close() {}
    }
}
