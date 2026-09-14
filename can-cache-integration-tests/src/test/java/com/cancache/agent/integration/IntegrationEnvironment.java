package com.cancache.agent.integration;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/** The topology is explicit: a missing service fails an integration run, never skips it. */
final class IntegrationEnvironment {
    static final Duration EVENTUAL_TIMEOUT = Duration.ofSeconds(integer("CAN_CACHE_WAIT_TIMEOUT_SECONDS", 60, 1, 600));
    static final Duration IO_TIMEOUT = Duration.ofSeconds(5);
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final HttpClient HTTP = HttpClient.newBuilder().connectTimeout(IO_TIMEOUT).build();
    private static final CacheEndpoint AGENT = new CacheEndpoint(env("CAN_CACHE_HOST", "127.0.0.1"),
            integer("CAN_CACHE_PORT", 11211, 1, 65535));
    private static final List<Node> NODES = nodesFromEnvironment();
    private static boolean ready;

    private IntegrationEnvironment() {}

    static CacheEndpoint agent() { return AGENT; }
    static List<Node> nodes() { return NODES; }
    static CanCacheClient connect(CacheEndpoint endpoint) throws IOException {
        return CanCacheClient.connect(endpoint.host(), endpoint.port(), IO_TIMEOUT);
    }

    static synchronized void awaitReady() throws Exception {
        if (ready) return;
        await("healthy registered agent topology", () -> assertHealthy(status()));
        List<CacheEndpoint> endpoints = new ArrayList<>();
        endpoints.add(AGENT);
        NODES.forEach(node -> endpoints.add(node.cache()));
        for (CacheEndpoint endpoint : endpoints) {
            await("VERSION at " + endpoint, () -> {
                try (CanCacheClient client = connect(endpoint)) {
                    assertTrue(client.version().startsWith("VERSION "), endpoint.toString());
                }
            });
        }
        // Agent registration alone does not prove that the applications discovered each other.
        await("cross-node cluster convergence", () -> {
            String prefix = "it:ready:" + UUID.randomUUID();
            List<String> keys = new ArrayList<>();
            try {
                for (int i = 0; i < NODES.size(); i++) {
                    String key = prefix + ':' + i;
                    keys.add(key);
                    try (CanCacheClient client = connect(NODES.get(i).cache())) {
                        assertEquals("STORED", client.set(key, i, 60, "ready-" + i));
                    }
                }
                for (Node node : NODES) {
                    try (CanCacheClient client = connect(node.cache())) {
                        for (int i = 0; i < keys.size(); i++) {
                            assertEquals("ready-" + i, client.getValue(keys.get(i)).orElseThrow().asString(), node.toString());
                        }
                    }
                }
            } finally {
                for (Node node : NODES) {
                    try (CanCacheClient client = connect(node.cache())) {
                        for (String key : keys) client.delete(key);
                    } catch (IOException ignored) { /* probes also expire after 60 seconds */ }
                }
            }
        });
        ready = true;
    }

    static JsonNode status() throws Exception {
        URI uri = uri(env("CAN_CACHE_AGENT_HOST", AGENT.host()), integer("CAN_CACHE_AGENT_HTTP_PORT", 8080, 1, 65535),
                env("CAN_CACHE_AGENT_STATUS_PATH", "/agent/instances"));
        return JSON.readTree(http(uri));
    }

    static String metrics(Node node) throws Exception { return http(node.metrics()); }

    static String http(URI uri) throws IOException, InterruptedException {
        HttpResponse<String> response = HTTP.send(HttpRequest.newBuilder(uri).timeout(IO_TIMEOUT).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 200) {
            throw new IOException("HTTP " + response.statusCode() + " from " + uri + ": " + response.body());
        }
        return response.body();
    }

    static Map<String, JsonNode> instances(JsonNode status) {
        assertTrue(status.path("instances").isArray(), status.toString());
        Map<String, JsonNode> result = new LinkedHashMap<>();
        status.path("instances").forEach(node -> {
            String address = node.path("address").asText();
            assertFalse(address.isBlank(), node.toString());
            assertNull(result.put(address, node), "Duplicate instance: " + address);
        });
        return result;
    }

    static void assertHealthy(JsonNode status) {
        assertEquals(NODES.size(), status.path("totalInstances").asInt(-1), status.toString());
        assertEquals(NODES.size(), status.path("healthyInstances").asInt(-1), status.toString());
        assertTrue(status.path("accepting").asBoolean(), status.toString());
        assertTrue(status.path("registrationListening").asBoolean(), status.toString());
        Map<String, JsonNode> actual = instances(status);
        assertEquals(NODES.stream().map(Node::address).collect(java.util.stream.Collectors.toSet()), actual.keySet());
        actual.forEach((address, node) -> assertEquals("UP", node.path("state").asText(), address));
    }

    static void await(String description, CheckedAssertion assertion) throws Exception {
        await(description, EVENTUAL_TIMEOUT, assertion);
    }

    static void await(String description, Duration timeout, CheckedAssertion assertion) throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        Throwable last = null;
        do {
            try {
                assertion.run();
                return;
            } catch (AssertionError | IOException | java.util.NoSuchElementException error) {
                last = error;
            }
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) break;
            Thread.sleep(Math.min(200, Math.max(1, Duration.ofNanos(remaining).toMillis())));
        } while (true);
        throw new AssertionError("Timed out after " + timeout + " waiting for " + description, last);
    }

    static List<Node> nodesFromEnvironment() {
        int count = integer("CAN_CACHE_APP_COUNT", 3, 2, 16);
        List<Node> nodes = new ArrayList<>(count);
        for (int i = 1; i <= count; i++) {
            String prefix = "CAN_CACHE_APP_" + i + '_';
            String legacy = "CAN_CACHE_APP" + i + '_';
            String host = env(prefix + "HOST", env(legacy + "HOST", "127.0.0.1"));
            int port = integer(prefix + "PORT", integer(legacy + "PORT", 11211 + i, 1, 65535), 1, 65535);
            int replicationPort = integer(prefix + "REPLICATION_PORT",
                    integer(legacy + "REPLICATION_PORT", 18080 + i, 1, 65535), 1, 65535);
            int httpPort = integer(prefix + "HTTP_PORT", 8080 + i, 1, 65535);
            nodes.add(new Node(new CacheEndpoint(host, port), new ReplicationTestClient.Endpoint(host, replicationPort),
                    uri(host, httpPort, env("CAN_CACHE_METRICS_PATH", "/metrics")),
                    env(prefix + "ADDRESS", host + ':' + port)));
        }
        return List.copyOf(nodes);
    }

    static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value.trim();
    }

    static int integer(String name, int fallback, int min, int max) {
        String value = env(name, Integer.toString(fallback));
        try {
            int parsed = Integer.parseInt(value);
            if (parsed >= min && parsed <= max) return parsed;
        } catch (NumberFormatException ignored) { }
        throw new IllegalArgumentException(name + " must be an integer in [" + min + ", " + max + "] (got " + value + ')');
    }

    static URI uri(String host, int port, String path) {
        try { return new URI("http", null, host, port, path.startsWith("/") ? path : '/' + path, null, null); }
        catch (URISyntaxException error) { throw new IllegalArgumentException("Invalid HTTP endpoint", error); }
    }

    @FunctionalInterface interface CheckedAssertion { void run() throws Exception; }
    record CacheEndpoint(String host, int port) { @Override public String toString() { return host + ':' + port; } }
    record Node(CacheEndpoint cache, ReplicationTestClient.Endpoint replication, URI metrics, String address) {}
}
