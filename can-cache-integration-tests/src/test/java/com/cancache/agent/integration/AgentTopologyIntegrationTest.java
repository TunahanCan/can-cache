package com.cancache.agent.integration;

import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class AgentTopologyIntegrationTest extends IntegrationTestSupport {
    @Test
    void allConfiguredNodesAreHealthyAndExposeTheirRegistrationMetadata() throws Exception {
        JsonNode status = IntegrationEnvironment.status();
        IntegrationEnvironment.assertHealthy(status);
        Map<String, JsonNode> instances = IntegrationEnvironment.instances(status);
        for (var node : IntegrationEnvironment.nodes()) {
            JsonNode actual = instances.get(node.address());
            assertFalse(actual.path("nodeId").asText().isBlank(), actual.toString());
            assertEquals(node.cache().port(), actual.path("cachePort").asInt());
            assertEquals(node.replication().port(), actual.path("replicationPort").asInt());
            assertTrue(actual.path("httpPort").asInt() > 0, actual.toString());
        }
    }

    @Test
    void heldAgentConnectionsReachEveryNodeAndTransferRequestAndResponseBytes() throws Exception {
        Map<String, JsonNode> before = IntegrationEnvironment.instances(IntegrationEnvironment.status());
        List<CanCacheClient> held = new ArrayList<>();
        try {
            // LEAST_CONN selects per connection. Closing each connection before the next would keep selecting
            // the same address on equal load, and cannot test load distribution.
            int count = IntegrationEnvironment.nodes().size() * 4;
            for (int i = 0; i < count; i++) {
                CanCacheClient client = agentClient();
                held.add(client);
                String key = key("routing-" + i);
                assertEquals("STORED", client.set(key, i, TTL, "routed-" + i));
                assertValue(client, key, "routed-" + i);
            }
            IntegrationEnvironment.await("traffic at every registered upstream", () -> {
                JsonNode status = IntegrationEnvironment.status();
                IntegrationEnvironment.assertHealthy(status);
                Map<String, JsonNode> after = IntegrationEnvironment.instances(status);
                for (var node : IntegrationEnvironment.nodes()) {
                    String address = node.address();
                    for (String metric : List.of("totalConnections", "bytesIn", "bytesOut")) {
                        assertTrue(after.get(address).path(metric).asLong() > before.get(address).path(metric).asLong(),
                                address + " did not increase " + metric + ": " + after.get(address));
                    }
                    assertTrue(after.get(address).path("activeConnections").asInt() > 0, address);
                }
                assertTrue(status.path("recentConnections").isArray(), status.toString());
            });
        } finally {
            Exception failure = null;
            for (CanCacheClient client : held) {
                try { client.close(); } catch (Exception error) { if (failure == null) failure = error; else failure.addSuppressed(error); }
            }
            if (failure != null) throw failure;
        }
        IntegrationEnvironment.await("released proxy sessions", () -> {
            Map<String, JsonNode> after = IntegrationEnvironment.instances(IntegrationEnvironment.status());
            for (var node : IntegrationEnvironment.nodes()) {
                assertTrue(after.get(node.address()).path("activeConnections").asInt()
                        <= before.get(node.address()).path("activeConnections").asInt(), node.address());
            }
        });
    }
}
