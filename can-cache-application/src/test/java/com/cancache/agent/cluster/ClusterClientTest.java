package com.cancache.agent.cluster;

import com.cancache.agent.codec.StringCodec;
import com.cancache.agent.cluster.handoff.HandoffRejectedException;
import com.cancache.agent.core.StoredValueCodec;
import com.cancache.agent.metric.MetricsRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.time.Duration;

import static org.junit.jupiter.api.Assertions.*;

class ClusterClientTest
{
    private ConsistentHashRing<Node<String, String>> ring;
    private HintedHandoffService handoff;
    private MetricsRegistry metrics;
    private ClusterClient client;
    private FakeNode leader;
    private FakeNode replica1;
    private FakeNode replica2;

    @BeforeEach
    void setup()
    {
        metrics = new MetricsRegistry();
        handoff = new HintedHandoffService(metrics);
        ring = new ConsistentHashRing<>(new ControlledHash(), 1);
        leader = new FakeNode("leader");
        replica1 = new FakeNode("replica1");
        replica2 = new FakeNode("replica2");
        ring.addNode(leader, bytes("leader"));
        ring.addNode(replica1, bytes("replica1"));
        ring.addNode(replica2, bytes("replica2"));
        client = new ClusterClient(ring, 3, StringCodec.UTF8, handoff);
    }

    @AfterEach
    void cleanup()
    {
        if (client != null) {
            client.close();
        }
    }

    @Nested
    class SetOperations
    {
        /**
         * Verifies that the set call returns false when the hash ring is empty.
         */
        @Test
        void shouldReturnFalseOnEmptyRingWhenSetIsCalled()
        {
            // Given
            ConsistentHashRing<Node<String, String>> emptyRing = new ConsistentHashRing<>(new ControlledHash(), 1);
            ClusterClient emptyClient = new ClusterClient(emptyRing, 3, StringCodec.UTF8, handoff);

            // When
            boolean result = emptyClient.set("clientKey", "value", null);

            // Then
            assertFalse(result, "Set should return false if no nodes are available in the ring");
        }

        /**
         * Demonstrates that true is returned when the quorum is met, and a failed node is added to the handoff queue.
         */
        @Test
        void shouldReturnTrueWhenQuorumReachedOnSet()
        {
            // Given
            replica1.failNextSet();

            // When
            boolean result = client.set("clientKey", "value", Duration.ofSeconds(1));

            // Then
            assertTrue(result, "Set should return true when a quorum of nodes succeeds");
            assertEquals(1, handoff.pendingFor(replica1.id()), "Hinted handoff should queue a message for the failed replica1");
            assertEquals(0, handoff.pendingFor(replica2.id()), "No messages should be queued for the successful replica2");
            assertEquals(0, handoff.pendingFor(leader.id()), "No messages should be queued for the successful leader");
        }

        /**
         * Verifies that an exception is thrown when the leader node fails and a quorum cannot be met.
         */
        @Test
        void shouldThrowExceptionWhenLeaderFailsAndNoQuorumOnSet()
        {
            // Given
            leader.throwNextSet();
            replica1.failNextSet();
            replica2.failNextSet();

            // When
            RuntimeException ex = assertThrows(RuntimeException.class, () -> client.set("clientKey", "value", null), "Should throw an exception if set quorum fails completely");

            // Then
            assertTrue(ex.getMessage().contains("set"), "Exception message should indicate a set failure");
            assertEquals(1, handoff.pendingFor(leader.id()), "Hinted handoff should queue a message for the failed leader");
            assertEquals(1, handoff.pendingFor(replica1.id()), "Hinted handoff should queue a message for the failed replica1");
            assertEquals(1, handoff.pendingFor(replica2.id()), "Hinted handoff should queue a message for the failed replica2");
        }
    }

    @Nested
    class HandoffAdmission
    {
        private void fillHandoff(String nodeId)
        {
            client.close();
            handoff = new HintedHandoffService(metrics, new HintedHandoffService.Settings(
                    1, 3, 1_048_576, 3_145_728, 3, Duration.ofHours(1)));
            handoff.recordSet(nodeId, "already-accepted", "retained", null);
            client = new ClusterClient(ring, 3, StringCodec.UTF8, handoff);
        }

        @ParameterizedTest
        @ValueSource(booleans = {false, true})
        void fullHandoffRejectsOnceEvenWhenOtherReplicasReachQuorum(boolean throwsOnWrite)
        {
            fillHandoff(leader.id());
            if (throwsOnWrite) leader.throwNextSet();
            else leader.failNextSet();

            assertThrows(HandoffRejectedException.class, () -> client.set("clientKey", "value", null));
            assertEquals("value", ReplicaRecord.liveValue(replica1.storedValue()));
            assertEquals("value", ReplicaRecord.liveValue(replica2.storedValue()));
            assertEquals(1, handoff.pendingFor(leader.id()));
            assertEquals(1, metrics.counter("hinted_handoff_rejected_total").get(),
                    "A rejected admission must not be caught and enqueued twice");
            handoff.replay(leader.id(), leader);
            assertEquals("retained", leader.storedValue(), "Previously accepted work must survive overload");
        }

        @Test
        void conditionalCommitDoesNotHideHandoffFailure()
        {
            assertTrue(client.set("clientKey", encodedValue("old", 0, 1L, 0), null));
            fillHandoff(replica1.id());
            replica1.failNextSet();

            assertThrows(HandoffRejectedException.class,
                    () -> client.compareAndSwap("clientKey", "new", 1L, null));
            assertEquals("new", ReplicaRecord.liveValue(leader.storedValue()));
            assertEquals("new", ReplicaRecord.liveValue(replica2.storedValue()));
            assertEquals(1, handoff.pendingFor(replica1.id()));
        }

        @Test
        void deletionDoesNotAcknowledgeAnUnretainedTombstone()
        {
            assertTrue(client.set("clientKey", "value", null));
            fillHandoff(replica1.id());
            replica1.failNextSet();

            assertThrows(HandoffRejectedException.class, () -> client.delete("clientKey"));
            assertNull(ReplicaRecord.liveValue(leader.storedValue()));
            assertNull(ReplicaRecord.liveValue(replica2.storedValue()));
            assertEquals(1, handoff.pendingFor(replica1.id()));
        }
    }

    @Nested
    class ReadOperations
    {
        /**
         * Verifies that the value is returned from the first successful replica.
         */
        @Test
        void shouldReturnFirstSuccessfulReplicaValueOnGet()
        {
            // Given
            replica1.preset("value");

            // When
            String result = client.get("clientKey");

            // Then
            assertEquals("value", result, "Get should return the value from the successful replica");
        }

        /**
         * Demonstrates that null is returned if no replicas yield a value.
         */
        @Test
        void shouldReturnNullWhenAllReplicasEmptyOnGet()
        {
            // Given (Replicas are empty by default)

            // When
            String result = client.get("clientKey");

            // Then
            assertNull(result, "Get should return null if the value doesn't exist on any replica");
        }

        /**
         * Verifies that the process continues to the next node and succeeds if the first node throws an exception.
         */
        @Test
        void shouldContinueToNextNodeOnExceptionDuringGet()
        {
            // Given
            leader.throwNextGet();
            replica1.preset("fallback-value");

            // When
            String result = client.get("clientKey");

            // Then
            assertEquals("fallback-value", result, "Get should fall back to the next replica and retrieve the value if the first one throws");
        }

        @Test
        void shouldRepairMissingReplicasInFastMode()
        {
            replica1.preset("repair-value");

            try (ClusterClient repairClient = clientWith(ReadRepairMode.FAST)) {
                String result = repairClient.get("clientKey");

                assertAll(
                        () -> assertEquals("repair-value", result),
                        () -> assertEquals("repair-value", leader.storedValue()),
                        () -> assertEquals("repair-value", replica2.storedValue()),
                        () -> assertEquals(2L, metrics.counter("read_repair_repairs_total").get())
                );
            }
        }

        @Test
        void shouldNotOverwriteDivergentReplicasDuringFastReadRepair()
        {
            leader.preset("value-a");
            replica1.preset("value-b");

            try (ClusterClient repairClient = clientWith(ReadRepairMode.FAST)) {
                String result = repairClient.get("clientKey");

                assertAll(
                        () -> assertEquals("value-a", result),
                        () -> assertEquals("value-b", replica1.storedValue()),
                        () -> assertEquals("value-a", replica2.storedValue()),
                        () -> assertEquals(1L, metrics.counter("read_repair_repairs_total").get()),
                        () -> assertEquals(1L, metrics.counter("read_repair_conflicts_total").get())
                );
            }
        }

        @Test
        void shouldPreserveMetadataTtlWhenRepairingMissingReplica()
        {
            long expireAt = System.currentTimeMillis() + 5_000L;
            String encoded = encodedValue("ttl-value", 7, 99L, expireAt);
            replica1.preset(encoded);

            try (ClusterClient repairClient = clientWith(ReadRepairMode.FAST)) {
                String result = repairClient.get("clientKey");

                assertAll(
                        () -> assertEquals(encoded, result),
                        () -> assertEquals(encoded, leader.storedValue()),
                        () -> assertNotNull(leader.lastTtl()),
                        () -> assertTrue(leader.lastTtl().toMillis() > 0),
                        () -> assertTrue(leader.lastTtl().toMillis() <= 5_000L)
                );
            }
        }

        @Test
        void shouldReturnQuorumValueAndRepairMissingReplicaInQuorumMode()
        {
            leader.preset("quorum-value");
            replica1.preset("quorum-value");

            try (ClusterClient repairClient = clientWith(ReadRepairMode.QUORUM)) {
                String result = repairClient.get("clientKey");

                assertAll(
                        () -> assertEquals("quorum-value", result),
                        () -> assertEquals("quorum-value", replica2.storedValue()),
                        () -> assertEquals(1L, metrics.counter("read_repair_repairs_total").get())
                );
            }
        }

        @Test
        void shouldUseReachableReplicaMajorityInQuorumMode()
        {
            leader.throwNextGet();
            replica1.preset("reachable-value");
            replica2.throwNextGet();

            try (ClusterClient repairClient = clientWith(ReadRepairMode.QUORUM, QuorumPolicy.DEGRADED)) {
                String result = repairClient.get("clientKey");

                assertAll(
                        () -> assertEquals("reachable-value", result),
                        () -> assertNull(leader.storedValue()),
                        () -> assertNull(replica2.storedValue()),
                        () -> assertEquals(0L, metrics.counter("read_repair_repairs_total").get())
                );
            }
        }

        @Test
        void shouldRequireFullReplicaSetMajorityInStrictQuorumMode()
        {
            leader.throwNextGet();
            replica1.preset("reachable-value");
            replica2.throwNextGet();

            try (ClusterClient repairClient = clientWith(ReadRepairMode.QUORUM, QuorumPolicy.STRICT)) {
                String result = repairClient.get("clientKey");

                assertAll(
                        () -> assertNull(result),
                        () -> assertEquals(1L, metrics.counter("read_repair_conflicts_total").get()),
                        () -> assertEquals(0L, metrics.counter("read_repair_repairs_total").get())
                );
            }
        }

        @Test
        void shouldReturnNullWhenQuorumModeCannotFindMajority()
        {
            leader.preset("value-a");
            replica1.preset("value-b");

            try (ClusterClient repairClient = clientWith(ReadRepairMode.QUORUM)) {
                String result = repairClient.get("clientKey");

                assertAll(
                        () -> assertNull(result),
                        () -> assertNull(replica2.storedValue()),
                        () -> assertEquals(1L, metrics.counter("read_repair_conflicts_total").get())
                );
            }
        }
    }

    @Nested
    class DeleteOperations
    {
        /**
         * Verifies that true is returned when two replicas successfully complete the deletion.
         */
        @Test
        void shouldReturnTrueWithQuorumOnDelete()
        {
            // Given
            assertTrue(client.set("clientKey", "value", null));
            replica2.failNextSet();

            // When
            boolean result = client.delete("clientKey");

            // Then
            assertTrue(result, "Delete should succeed when quorum is met");
            assertEquals(1, handoff.pendingFor(replica2.id()), "Failed replica should have a queued handoff item");
        }

        /**
         * Demonstrates that false is returned and a hint is saved when the quorum cannot be met.
         */
        @Test
        void shouldReturnFalseWithoutQuorumOnDelete()
        {
            // Given
            assertTrue(client.set("clientKey", "value", null));
            leader.failNextSet();
            replica1.failNextSet();

            // When
            boolean result = client.delete("clientKey");

            // Then
            assertFalse(result, "Delete should fail when quorum is not met");
            assertEquals(1, handoff.pendingFor(replica1.id()), "Handoff hint should be saved for replica1");
            assertEquals(0, handoff.pendingFor(replica2.id()), "No handoff hint should be saved for successful replica2");
        }
    }

    @Nested
    class CasOperations
    {
        /**
         * Verifies that the CAS operation returns true when the quorum is met.
         */
        @Test
        void shouldReturnTrueWithQuorumOnCompareAndSwap()
        {
            // Given
            assertTrue(client.set("clientKey", encodedValue("old", 0, 1L, 0), null));
            replica2.failNextSet();

            // When
            boolean result = client.compareAndSwap("clientKey", "v", 1L, Duration.ofSeconds(1));

            // Then
            assertTrue(result, "CAS should succeed when quorum is met");
            assertEquals(1, handoff.pendingFor(replica2.id()), "A failed replica receives the already committed CAS record");
        }

        /**
         * Demonstrates that an exception is thrown when the leader fails and a quorum cannot be met.
         */
        @Test
        void shouldThrowWhenLeaderFailsOnCompareAndSwap()
        {
            // Given
            assertTrue(client.set("clientKey", encodedValue("old", 0, 1L, 0), null));
            leader.throwNextGet();

            // When
            RuntimeException ex = assertThrows(RuntimeException.class, () -> client.compareAndSwap("clientKey", "v", 1L, null), "Exception expected when CAS quorum fails");

            // Then
            assertTrue(ex.getMessage().contains("Primary unavailable"));
            assertEquals(0, handoff.pendingFor(leader.id()), "An uncommitted CAS must never be replayed later");
        }
    }

    @Nested
    class MaintenanceOperations
    {
        /**
         * Verifies that the clear call is executed across all nodes.
         */
        @Test
        void shouldInstallSameFlushGenerationOnAllNodes()
        {
            // Given / When
            client.clear();

            // Then
            assertNotNull(leader.flush);
            assertFalse(leader.flush.isEmpty());
            assertEquals(leader.flush.active(), leader.flush.latest());
            assertEquals(leader.flush, replica1.flush);
            assertEquals(leader.flush, replica2.flush);
        }
    }

    private static byte[] bytes(String value)
    {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private ClusterClient clientWith(ReadRepairMode mode)
    {
        return clientWith(mode, QuorumPolicy.DEGRADED);
    }

    private ClusterClient clientWith(ReadRepairMode mode, QuorumPolicy quorumPolicy)
    {
        return new ClusterClient(ring, 3, StringCodec.UTF8, handoff, metrics,
                new ClusterClient.ReadRepairSettings(true, mode, false, quorumPolicy, 4, 1024, 0));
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
            if (idx >= 0)
            {
                vnode = Integer.parseInt(text.substring(idx + 1));
                text = text.substring(0, idx);
            }
            return switch (text)
            {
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
        private boolean failSet;
        private boolean throwSet;
        private boolean failDelete;
        private boolean throwDelete;
        private boolean failCas;
        private boolean throwCas;
        private boolean throwGet;
        private String storedValue;
        private Duration lastTtl;
        private FlushState.Snapshot flush;

        FakeNode(String id)
        {
            this.id = id;
        }

        void failNextSet()
        {
            this.failSet = true;
        }

        void throwNextSet()
        {
            this.throwSet = true;
        }

        void failNextDelete()
        {
            this.failDelete = true;
        }

        void failNextCas()
        {
            this.failCas = true;
        }

        void throwNextCas()
        {
            this.throwCas = true;
        }

        void throwNextGet()
        {
            this.throwGet = true;
        }

        void preset(String value)
        {
            this.storedValue = value;
        }

        String storedValue()
        {
            return storedValue;
        }

        Duration lastTtl()
        {
            return lastTtl;
        }

        @Override
        public boolean set(String key, String value, Duration ttl)
        {
            if (throwSet)
            {
                throwSet = false;
                throw new RuntimeException("set-fail-" + id);
            }
            if (failSet)
            {
                failSet = false;
                return false;
            }
            storedValue = value;
            lastTtl = ttl;
            return true;
        }

        @Override
        public String get(String key)
        {
            if (throwGet)
            {
                throwGet = false;
                throw new RuntimeException("get-fail-" + id);
            }
            return storedValue;
        }

        @Override
        public boolean delete(String key)
        {
            if (throwDelete)
            {
                throwDelete = false;
                throw new RuntimeException("delete-fail-" + id);
            }
            if (failDelete)
            {
                failDelete = false;
                return false;
            }
            storedValue = null;
            return true;
        }

        @Override
        public boolean compareAndSwap(String key, String value, long expectedCas, Duration ttl)
        {
            if (throwCas)
            {
                throwCas = false;
                throw new RuntimeException("cas-fail-" + id);
            }
            if (failCas)
            {
                failCas = false;
                return false;
            }
            storedValue = value;
            return true;
        }

        @Override
        public void clear()
        {
            storedValue = null;
        }

        @Override
        public void installFlush(FlushState.Snapshot snapshot) {
            flush = snapshot;
        }

        @Override
        public String id()
        {
            return id;
        }
    }
}
