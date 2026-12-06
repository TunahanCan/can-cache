package com.cancache.agent.cluster;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class ConsistentHashRingTest
{
    private ConsistentHashRing<String> ring;

    @BeforeEach
    void setup()
    {
        ring = new ConsistentHashRing<>(new ControlledHash(), 3);
    }

    @Nested
    class NodeManagement
    {
        /**
         * Verifies that when nodes are added, they are returned as a unique list.
         */
        @Test
        void shouldReturnUniqueListWhenNodesAdded()
        {
            // Given / When
            ring.addNode("A", bytes("A"));
            ring.addNode("B", bytes("B"));
            
            // Then
            assertEquals(List.of("A", "B"), ring.nodes(), "Added nodes should be present in the ring");
        }

        /**
         * Shows that when a node is removed, it is omitted from the replica list.
         */
        @Test
        void shouldClearVirtualNodesWhenNodeRemoved()
        {
            // Given
            ring.addNode("A", bytes("A"));
            ring.addNode("B", bytes("B"));
            
            // When
            ring.removeNode("B", bytes("B"));
            
            // Then
            assertEquals(List.of("A"), ring.nodes(), "Removed node should no longer be present");
            assertEquals(List.of("A"), ring.getReplicas(bytes("key"), 2), "Removed node should not be returned as a replica");
        }

        @Test
        void collidingTokensKeepBothNodesAndUseTheSameOrderAcrossDiscoveryOrders()
        {
            var first = new ConsistentHashRing<String>(Arrays::hashCode, 64);
            var second = new ConsistentHashRing<String>(Arrays::hashCode, 64);
            first.addNode("Aa", bytes("Aa"));
            first.addNode("BB", bytes("BB"));
            second.addNode("BB", bytes("BB"));
            second.addNode("Aa", bytes("Aa"));

            assertEquals(List.of("Aa", "BB"), first.getReplicas(bytes("key"), 2));
            assertEquals(first.getReplicas(bytes("key"), 2), second.getReplicas(bytes("key"), 2));
            first.removeNode("Aa", bytes("Aa"));
            assertEquals(List.of("BB"), first.nodes());
        }

        @Test
        void removalOfAnOldEndpointCannotRemoveItsReplacement()
        {
            ring.addNode("old-endpoint", bytes("A"));
            ring.addNode("new-endpoint", bytes("A"));
            ring.removeNode("old-endpoint", bytes("A"));

            assertEquals(List.of("new-endpoint"), ring.nodes());
        }
    }

    @Nested
    class ReplicaSelection
    {
        /**
         * Verifies that replicas are returned in the determined order without duplicates.
         */
        @Test
        void shouldReturnRequestedNodesInOrderOnGetReplicas()
        {
            // Given
            ring.addNode("A", bytes("A"));
            ring.addNode("B", bytes("B"));
            ring.addNode("C", bytes("C"));
            
            // When
            List<String> replicas = ring.getReplicas(bytes("key"), 3);
            
            // Then
            assertEquals(List.of("A", "B", "C"), replicas, "Replicas should be returned in expected order based on consistent hashing");
        }

        /**
         * Shows that when there are fewer nodes than requested, all available nodes are returned.
         */
        @Test
        void shouldLimitToAvailableNodesOnGetReplicas()
        {
            // Given
            ring.addNode("A", bytes("A"));
            ring.addNode("B", bytes("B"));
            
            // When
            List<String> replicas = ring.getReplicas(bytes("key"), 5);
            
            // Then
            assertEquals(List.of("A", "B"), replicas, "Returned replicas should not exceed available nodes");
        }

        /**
         * Verifies that requesting replicas from an empty ring produces an empty list.
         */
        @Test
        void shouldReturnEmptyListForEmptyRingOnGetReplicas()
        {
            // Given (empty ring)

            // When
            List<String> replicas = ring.getReplicas(bytes("key"), 2);
            
            // Then
            assertTrue(replicas.isEmpty(), "Empty list should be returned when there are no nodes in the ring");
        }
    }

    private static byte[] bytes(String value)
    {
        return value.getBytes(StandardCharsets.UTF_8);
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
                case "A" -> 100 + vnode;
                case "B" -> 200 + vnode;
                case "C" -> 300 + vnode;
                case "key" -> 50;
                default -> text.hashCode();
            };
        }
    }
}
