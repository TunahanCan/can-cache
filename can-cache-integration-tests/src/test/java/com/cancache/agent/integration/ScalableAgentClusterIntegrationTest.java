package com.cancache.agent.integration;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class ScalableAgentClusterIntegrationTest extends IntegrationTestSupport {
    @Test
    void agentAndDirectWritesPreserveBinaryPayloadAndFlagsAcrossEveryApplication() throws Exception {
        Map<String, ExpectedValue> values = new LinkedHashMap<>();
        List<IntegrationEnvironment.CacheEndpoint> writers = new ArrayList<>();
        writers.add(IntegrationEnvironment.agent());
        IntegrationEnvironment.nodes().forEach(node -> writers.add(node.cache()));
        Random random = new Random(8291);
        for (int i = 0; i < writers.size(); i++) {
            try (CanCacheClient client = IntegrationEnvironment.connect(writers.get(i))) {
                for (int j = 0; j < 4; j++) {
                    String key = key("writer-" + i + '-' + j);
                    byte[] payload = new byte[1024 + j * 4096];
                    random.nextBytes(payload);
                    int flags = 100 + i;
                    assertEquals("STORED", client.set(key, flags, TTL, payload));
                    values.put(key, new ExpectedValue(payload, flags));
                }
            }
        }
        // Cluster writes acknowledge replication; fresh connections must read the acknowledged value immediately.
        for (int round = 0; round < 3; round++) {
            for (var endpoint : writers) {
                try (CanCacheClient client = IntegrationEnvironment.connect(endpoint)) {
                    var actual = client.getValues(values.keySet().toArray(String[]::new));
                    assertEquals(values.keySet(), actual.keySet(), endpoint.toString());
                    for (var entry : values.entrySet()) {
                        assertArrayEquals(entry.getValue().payload(), actual.get(entry.getKey()).data(), endpoint + ": " + entry.getKey());
                        assertEquals(entry.getValue().flags(), actual.get(entry.getKey()).flags(), endpoint.toString());
                    }
                }
            }
        }
    }

    @Test
    void crossNodeUpdatesAndDeletionNeverReturnAnOlderValue() throws Exception {
        String key = key("update-delete");
        for (int i = 0; i < IntegrationEnvironment.nodes().size(); i++) {
            try (CanCacheClient writer = IntegrationEnvironment.connect(IntegrationEnvironment.nodes().get(i).cache())) {
                assertEquals("STORED", writer.set(key, i, TTL, "version-" + i));
            }
            for (var readerNode : IntegrationEnvironment.nodes()) {
                try (CanCacheClient reader = IntegrationEnvironment.connect(readerNode.cache())) {
                    assertValue(reader, key, "version-" + i);
                }
            }
        }
        try (CanCacheClient client = agentClient()) { assertEquals("DELETED", client.delete(key)); }
        for (int round = 0; round < 3; round++) {
            for (var node : IntegrationEnvironment.nodes()) {
                try (CanCacheClient client = IntegrationEnvironment.connect(node.cache())) {
                    assertTrue(client.getValue(key).isEmpty(), "Deleted key resurrected at " + node.address());
                }
            }
        }
    }

    @Test
    void simultaneousAddAcrossAgentSessionsAdmitsExactlyOneWriter() throws Exception {
        String key = key("add-race");
        List<String> responses = race(8, (client, index) -> client.add(key, index, TTL, "writer-" + index));
        assertEquals(1, responses.stream().filter("STORED"::equals).count(), responses.toString());
        assertEquals(7, responses.stream().filter("NOT_STORED"::equals).count(), responses.toString());
        String winner = "writer-" + responses.indexOf("STORED");
        for (var node : IntegrationEnvironment.nodes()) {
            try (CanCacheClient client = IntegrationEnvironment.connect(node.cache())) { assertValue(client, key, winner); }
        }
    }

    @Test
    void simultaneousCasWithSameTokenAdmitsExactlyOneWriter() throws Exception {
        String key = key("cas-race");
        long token;
        try (CanCacheClient client = agentClient()) {
            assertEquals("STORED", client.set(key, 0, TTL, "initial"));
            token = client.gets(key).get(key).cas();
        }
        List<String> responses = race(8, (client, index) -> client.cas(key, index, TTL, "writer-" + index, token));
        assertEquals(1, responses.stream().filter("STORED"::equals).count(), responses.toString());
        assertEquals(7, responses.stream().filter("EXISTS"::equals).count(), responses.toString());
        String winner = "writer-" + responses.indexOf("STORED");
        for (var node : IntegrationEnvironment.nodes()) {
            try (CanCacheClient client = IntegrationEnvironment.connect(node.cache())) { assertValue(client, key, winner); }
        }
    }

    private List<String> race(int workers, Mutation mutation) throws Exception {
        CyclicBarrier start = new CyclicBarrier(workers);
        List<CanCacheClient> clients = new ArrayList<>();
        try (var executor = Executors.newFixedThreadPool(workers)) {
            for (int i = 0; i < workers; i++) clients.add(agentClient());
            List<Callable<String>> tasks = new ArrayList<>();
            for (int i = 0; i < workers; i++) {
                int index = i;
                tasks.add(() -> { start.await(10, TimeUnit.SECONDS); return mutation.run(clients.get(index), index); });
            }
            List<Future<String>> results = executor.invokeAll(tasks, 20, TimeUnit.SECONDS);
            List<String> responses = new ArrayList<>();
            for (Future<String> result : results) responses.add(result.get());
            return responses;
        } finally {
            for (CanCacheClient client : clients) client.close();
        }
    }

    @FunctionalInterface private interface Mutation { String run(CanCacheClient client, int index) throws Exception; }
    private record ExpectedValue(byte[] payload, int flags) {}
}
