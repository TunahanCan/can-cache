package com.cancache.agent.service;

import com.cancache.agent.config.AgentConfig;
import com.cancache.agent.model.InstanceMetadata;
import com.cancache.agent.model.NodeStats;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.net.NetClient;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

class RegistrationServiceTest {

    @Test
    void subsecondLeaseAcknowledgementShouldMatchTheRoutingDeadline() throws Exception {
        try (Fixture fixture = new Fixture(Optional.empty(), Duration.ofMillis(100))) {
            assertEquals("OK REGISTERED cache-node:11212 lease-ms=100", fixture.send("REGISTER cache-node 11212"));
            NodeStats node = fixture.registry.all().getFirst();
            assertEquals(node.lastRegistration().plusMillis(100), node.registrationExpiresAt());
            fixture.clock.addAndGet(99);
            assertEquals(List.of(node), fixture.registry.ready());
            fixture.clock.incrementAndGet();
            assertTrue(fixture.registry.ready().isEmpty(), "Routing must stop at the acknowledged deadline before periodic cleanup");
        }
    }

    @Test
    void registrationProtocolShouldAuthenticateAndAcknowledgeAcceptedLeases() throws Exception {
        Vertx vertx = Vertx.vertx();
        NetClient client = vertx.createNetClient();
        AgentConfig config = config();
        UpstreamRegistry registry = new UpstreamRegistry();
        MetricsModel metrics = new MetricsModel();
        HealthService healthService = new HealthService();
        healthService.config = config;
        healthService.registry = registry;
        healthService.metrics = metrics;
        healthService.probe = ignored -> Future.succeededFuture();

        RegistrationService service = new RegistrationService();
        service.vertx = vertx;
        service.config = config;
        service.registry = registry;
        service.metrics = metrics;
        service.healthService = healthService;

        try {
            service.start();

            String unauthorized = request(client, service.actualPort(),
                    "REGISTER cache-node 11212 wrong-token\n");
            assertTrue(unauthorized.startsWith("ERROR UNAUTHORIZED "));
            assertEquals(0, registry.total());

            String accepted = request(client, service.actualPort(),
                    "REGISTER cache-node 11212 shared-token\n");
            assertEquals("OK REGISTERED cache-node:11212 lease-ms=15000", accepted);
            assertEquals(1, registry.total());

            String capacityReached = request(client, service.actualPort(),
                    "REGISTER another-node 11213 shared-token\n");
            assertTrue(capacityReached.startsWith("ERROR CAPACITY "));
            assertEquals(1, registry.total());
        } finally {
            service.stop();
            healthService.stop();
            client.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
            vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void metadataRegistrationShouldAuthenticateBeforeParsingAndLeaveRejectedLeasesUntouched() throws Exception {
        try (Fixture fixture = new Fixture(Optional.of("shared-token"))) {
            String nodeId = encoded("cache düğümü <1>");
            assertEquals("OK REGISTERED cache-node:11212 lease-ms=15000",
                    fixture.send("REGISTER_META cache-node 11212 shared-token " + nodeId + " 8081 replication-node 18081"));
            NodeStats node = fixture.registry.all().getFirst();
            InstanceMetadata expected = new InstanceMetadata("cache düğümü <1>", 8081, "replication-node", 18081);
            assertEquals(expected, node.metadata());
            Instant firstRegistration = node.registeredAt();
            Instant firstExpiry = node.registrationExpiresAt();
            fixture.clock.addAndGet(1000);

            assertTrue(fixture.send("REGISTER_META cache-node 11212 wrong-token %%% not-a-port invalid/host -1")
                    .startsWith("ERROR UNAUTHORIZED "));
            for (String metadata : List.of(
                    "%%% 8082 replication-node 18082",
                    encoded("bad\nnode") + " 8082 replication-node 18082",
                    encoded("x".repeat(129)) + " 8082 replication-node 18082",
                    nodeId + " -1 replication-node 18082",
                    nodeId + " 65536 replication-node 18082",
                    nodeId + " 8082 replication-node 65536",
                    nodeId + " 8082 invalid/host 18082")) {
                assertTrue(fixture.send("REGISTER_META cache-node 11212 shared-token " + metadata)
                        .startsWith("ERROR INVALID_METADATA "), metadata);
            }
            assertEquals(1, fixture.registry.total());
            assertEquals(expected, node.metadata());
            assertEquals(firstRegistration, node.lastRegistration());
            assertEquals(firstExpiry, node.registrationExpiresAt());

            assertTrue(fixture.send("REGISTER_META cache-node 11212 shared-token " + nodeId + " 9091 replication-node 19081")
                    .startsWith("OK REGISTERED "));
            assertSame(node, fixture.registry.all().getFirst());
            assertEquals(firstRegistration, node.registeredAt());
            assertEquals(firstRegistration.plusSeconds(1), node.lastRegistration());
            assertEquals(firstExpiry.plusSeconds(1), node.registrationExpiresAt());
            assertEquals(9091, node.metadata().httpPort());
            assertEquals(19081, node.metadata().replicationPort());
        }
    }

    @Test
    void tokenlessMetadataAndLegacyRegistrationShouldPreserveUnknownEndpoints() throws Exception {
        try (Fixture fixture = new Fixture(Optional.empty())) {
            String nodeId = encoded("local-node-1");
            assertTrue(fixture.send("REGISTER_META cache-node 11212 " + nodeId + " 0 unused 0")
                    .startsWith("OK REGISTERED "));
            NodeStats node = fixture.registry.all().getFirst();
            assertEquals("local-node-1", node.metadata().nodeId());
            assertNull(node.metadata().httpPort());
            assertNull(node.metadata().replicationHost());
            assertNull(node.metadata().replicationPort());

            fixture.clock.addAndGet(1000);
            assertTrue(fixture.send("REGISTER_META cache-node 11212 " + nodeId + " 8081 replication-node 18081")
                    .startsWith("OK REGISTERED "));
            assertEquals(8081, node.metadata().httpPort());
            fixture.clock.addAndGet(1000);
            assertTrue(fixture.send("REGISTER cache-node 11212").startsWith("OK REGISTERED "));
            assertSame(node, fixture.registry.all().getFirst());
            assertNull(node.metadata(), "A legacy renewal must not retain ports from a previous process");
            assertEquals(node.registeredAt().plusSeconds(2), node.lastRegistration());
        }
    }

    @Test
    void metadataShouldSupportLongValidFieldsWhileRetainingBoundedLegacyAndMetadataRequests() throws Exception {
        String token = "t".repeat(128);
        try (Fixture fixture = new Fixture(Optional.of(token))) {
            String nodeId = "節".repeat(128);
            String host = "n".repeat(253);
            String command = "REGISTER_META " + host + " 11212 " + token + " " + encoded(nodeId)
                    + " 8081 " + host + " 18081";
            assertTrue(command.length() > 512);
            assertTrue(command.length() < 2048);
            assertTrue(fixture.send(command).startsWith("OK REGISTERED "));
            NodeStats node = fixture.registry.all().getFirst();
            InstanceMetadata metadata = node.metadata();
            assertEquals(nodeId, metadata.nodeId());
            assertEquals(host, metadata.replicationHost());

            fixture.clock.addAndGet(1000);
            assertTrue(fixture.send(command + " ".repeat(2048)).startsWith("ERROR MESSAGE_TOO_LARGE "));
            assertTrue(fixture.send("REGISTER " + host + " 11212 " + token + " ".repeat(512))
                    .startsWith("ERROR MESSAGE_TOO_LARGE "));
            assertEquals(1, fixture.registry.total());
            assertEquals(metadata, node.metadata());
            assertEquals(node.registeredAt(), node.lastRegistration());
        }
    }

    private static String encoded(String value) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(value.getBytes(StandardCharsets.UTF_8));
    }

    private static final class Fixture implements AutoCloseable {
        final AtomicLong clock = new AtomicLong(1_700_000_000_000L);
        final UpstreamRegistry registry = new UpstreamRegistry(clock::get);
        final Vertx vertx = Vertx.vertx();
        final NetClient client = vertx.createNetClient();
        final HealthService health = new HealthService();
        final RegistrationService service = new RegistrationService();

        Fixture(Optional<String> token) {
            this(token, Duration.ofSeconds(15));
        }

        Fixture(Optional<String> token, Duration ttl) {
            AgentConfig config = config(token, ttl);
            MetricsModel metrics = new MetricsModel();
            health.config = config;
            health.registry = registry;
            health.metrics = metrics;
            health.probe = ignored -> Future.succeededFuture();
            service.vertx = vertx;
            service.config = config;
            service.registry = registry;
            service.metrics = metrics;
            service.healthService = health;
            service.start();
        }

        String send(String command) throws Exception {
            return request(client, service.actualPort(), command + "\n");
        }

        @Override
        public void close() throws Exception {
            service.stop();
            health.stop();
            client.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
            vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    private static String request(NetClient client, int port, String command) throws Exception {
        CompletableFuture<String> response = new CompletableFuture<>();
        client.connect(port, "127.0.0.1")
                .onSuccess(socket -> {
                    StringBuilder payload = new StringBuilder();
                    socket.handler(buffer -> {
                        payload.append(buffer);
                        int newline = payload.indexOf("\n");
                        if (newline >= 0) {
                            response.complete(payload.substring(0, newline).strip());
                        }
                    });
                    socket.exceptionHandler(response::completeExceptionally);
                    socket.write(command).onFailure(response::completeExceptionally);
                })
                .onFailure(response::completeExceptionally);
        return response.get(5, TimeUnit.SECONDS);
    }

    private static AgentConfig config() {
        return config(Optional.of("shared-token"));
    }

    private static AgentConfig config(Optional<String> registrationToken) {
        return config(registrationToken, Duration.ofSeconds(15));
    }

    private static AgentConfig config(Optional<String> registrationToken, Duration leaseTtl) {
        AgentConfig.Registration registration = new AgentConfig.Registration() {
            @Override
            public boolean enabled() {
                return true;
            }

            @Override
            public String host() {
                return "127.0.0.1";
            }

            @Override
            public int port() {
                return 0;
            }

            @Override
            public Duration ttl() {
                return leaseTtl;
            }

            @Override
            public Duration cleanupInterval() {
                return Duration.ofSeconds(2);
            }

            @Override
            public Duration readTimeout() {
                return Duration.ofSeconds(1);
            }

            @Override
            public int maxConnections() {
                return 8;
            }

            @Override
            public int maxNodes() {
                return 1;
            }

            @Override
            public Optional<String> token() {
                return registrationToken;
            }
        };
        AgentConfig.Health health = new AgentConfig.Health() {
            @Override
            public Duration interval() {
                return Duration.ofSeconds(2);
            }

            @Override
            public Duration connectTimeout() {
                return Duration.ofSeconds(1);
            }

            @Override
            public int healthyThreshold() {
                return 1;
            }

            @Override
            public int unhealthyThreshold() {
                return 1;
            }

            @Override
            public int passiveFailureThreshold() {
                return 2;
            }
        };

        return new AgentConfig() {
            @Override
            public Listen listen() {
                return null;
            }

            @Override
            public Discovery discovery() {
                return null;
            }

            @Override
            public Upstream upstream() {
                return null;
            }

            @Override
            public Health health() {
                return health;
            }

            @Override
            public Selection selection() {
                return null;
            }

            @Override
            public Timeouts timeouts() {
                return null;
            }

            @Override
            public Registration registration() {
                return registration;
            }

            @Override
            public Dashboard dashboard() {
                return null;
            }

            @Override
            public Shutdown shutdown() {
                return null;
            }
        };
    }
}
