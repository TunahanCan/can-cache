package com.cancache.agent.integration;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class ReplicationRepairIntegrationTest extends IntegrationTestSupport {
    @Test
    void clientReadRecoversAReplicaHoleAndPreservesStoredMetadata() throws Exception {
        ReplicaFixture fixture = replicaHole("read-repair");
        try (CanCacheClient client = IntegrationEnvironment.connect(fixture.missing().getFirst().cache())) {
            var value = client.gets(fixture.key()).get(fixture.key());
            assertNotNull(value, "Cluster read should find the remaining replica");
            assertEquals("repair-value", value.asString());
            assertEquals(71, value.flags());
            assertEquals(fixture.cas(), value.cas());
        }
        awaitReplicaCopies(fixture);
    }

    @Test
    void antiEntropyRestoresReplicaHolesWithoutAnyMemcachedRead() throws Exception {
        ReplicaFixture fixture = replicaHole("anti-entropy");
        // Replication GET accesses only a node's local engine and cannot trigger ClusterClient read repair.
        awaitReplicaCopies(fixture);
    }

    private ReplicaFixture replicaHole(String suffix) throws Exception {
        String key = key(suffix);
        long cas;
        try (CanCacheClient client = agentClient()) {
            assertEquals("STORED", client.set(key, 71, TTL, "repair-value"));
            cas = client.gets(key).get(key).cas();
        }
        // Observe actual placement instead of assuming that node1/node2 own every key when APP_COUNT > RF.
        List<IntegrationEnvironment.Node> replicas = new ArrayList<>();
        String encoded = null;
        for (var node : IntegrationEnvironment.nodes()) {
            try (ReplicationTestClient client = ReplicationTestClient.connect(node.replication())) {
                var value = client.get(key);
                if (value.isPresent()) {
                    replicas.add(node);
                    if (encoded == null) encoded = value.get();
                    else assertEquals(encoded, value.get(), "Replica metadata diverged before fault injection");
                }
            }
        }
        assertTrue(replicas.size() >= 2, "Repair requires at least two physical replicas; observed " + replicas);
        List<IntegrationEnvironment.Node> missing = List.copyOf(replicas.subList(1, replicas.size()));
        for (var node : missing) {
            try (ReplicationTestClient client = ReplicationTestClient.connect(node.replication())) {
                assertTrue(client.delete(key), "Fault injection must remove an existing local copy: " + node.address());
            }
        }
        return new ReplicaFixture(key, encoded, cas, missing);
    }

    private static void awaitReplicaCopies(ReplicaFixture fixture) throws Exception {
        IntegrationEnvironment.await("physical replica repair for " + fixture.key(), () -> {
            for (var node : fixture.missing()) {
                try (ReplicationTestClient client = ReplicationTestClient.connect(node.replication())) {
                    assertEquals(fixture.encoded(), client.get(fixture.key()).orElse(null), node.address());
                }
            }
        });
    }

    private record ReplicaFixture(String key, String encoded, long cas, List<IntegrationEnvironment.Node> missing) {}
}
