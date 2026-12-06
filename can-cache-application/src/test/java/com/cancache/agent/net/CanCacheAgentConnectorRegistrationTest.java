package com.cancache.agent.net;

import com.cancache.agent.config.AppProperties;
import com.cancache.agent.cluster.Node;
import com.cancache.agent.cluster.coordination.ReplicationServer;
import io.quarkus.value.registry.ValueRegistry;
import io.quarkus.vertx.http.HttpServer;
import io.vertx.core.Vertx;
import io.vertx.core.Future;
import io.vertx.core.net.NetClient;
import io.vertx.core.net.NetServer;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CanCacheAgentConnectorRegistrationTest {

    @Test
    void startupWaitBelowOneHundredMillisecondsShouldReportUnreachableInsteadOfInvalidClampBounds() {
        AppProperties base = properties(1, "cache-token");
        AppProperties.Agent agent = (AppProperties.Agent) Proxy.newProxyInstance(AppProperties.class.getClassLoader(),
                new Class<?>[]{AppProperties.Agent.class}, (proxy, method, args) -> switch (method.getName()) {
                    case "requiredOnStartup" -> true;
                    case "startupWait" -> Duration.ofMillis(50);
                    default -> method.invoke(base.agent(), args);
                });
        AppProperties properties = (AppProperties) Proxy.newProxyInstance(AppProperties.class.getClassLoader(),
                new Class<?>[]{AppProperties.class}, (proxy, method, args) -> method.getName().equals("agent")
                        ? agent : method.invoke(base, args));
        NetClient client = (NetClient) Proxy.newProxyInstance(NetClient.class.getClassLoader(),
                new Class<?>[]{NetClient.class}, (proxy, method, args) -> switch (method.getName()) {
                    case "connect" -> Future.failedFuture("controlled connection refusal");
                    case "close" -> Future.succeededFuture();
                    default -> throw new UnsupportedOperationException(method.getName());
                });
        Vertx vertx = (Vertx) Proxy.newProxyInstance(Vertx.class.getClassLoader(), new Class<?>[]{Vertx.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "createNetClient" -> client;
                    case "setTimer" -> 1L;
                    case "cancelTimer" -> true;
                    default -> throw new UnsupportedOperationException(method.getName());
                });
        CanCacheAgentConnector connector = new CanCacheAgentConnector(vertx, properties);
        try {
            var failure = assertThrows(IllegalStateException.class, connector::start);
            assertTrue(failure.getMessage().contains("unreachable"));
            assertTrue(failure.getMessage().contains("after waiting 50 ms"));
        } finally {
            connector.stop();
        }
    }

    @Test
    void shouldSendTokenAndWaitForRegistrationAcknowledgement() throws Exception {
        Vertx vertx = Vertx.vertx();
        CompletableFuture<String> command = new CompletableFuture<>();
        CompletableFuture<Void> acknowledgedConnectionClosed = new CompletableFuture<>();
        NetServer fakeAgent = vertx.createNetServer();

        fakeAgent.connectHandler(socket -> {
            StringBuilder request = new StringBuilder();
            socket.handler(buffer -> {
                request.append(buffer);
                int newline = request.indexOf("\n");
                if (newline < 0 || command.isDone()) {
                    return;
                }

                String line = request.substring(0, newline + 1);
                command.complete(line);
                socket.closeHandler(ignored -> acknowledgedConnectionClosed.complete(null));
                socket.write("OK REGISTERED cache-node:11212 lease-ms=15000\n");
            });
        });

        CanCacheAgentConnector connector = null;
        try {
            int port = fakeAgent.listen(0, "127.0.0.1")
                    .toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS)
                    .actualPort();
            connector = new CanCacheAgentConnector(vertx, properties(port, "cache-token"));

            connector.start();

            assertEquals("REGISTER cache-node 11212 cache-token\n", command.get(5, TimeUnit.SECONDS));
            acknowledgedConnectionClosed.get(5, TimeUnit.SECONDS);
        } finally {
            if (connector != null) {
                connector.stop();
            }
            fakeAgent.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
            vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void shouldRejectWhitespaceInRegistrationTokenBeforeOpeningClients() throws Exception {
        Vertx vertx = Vertx.vertx();
        CanCacheAgentConnector connector = new CanCacheAgentConnector(vertx, properties(1, "bad token"));
        try {
            assertThrows(IllegalArgumentException.class, connector::start);
        } finally {
            connector.stop();
            vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void shouldRejectOversizedRegistrationTokenBeforeOpeningClients() throws Exception {
        Vertx vertx = Vertx.vertx();
        CanCacheAgentConnector connector = new CanCacheAgentConnector(vertx, properties(1, "x".repeat(129)));
        try {
            assertThrows(IllegalArgumentException.class, connector::start);
        } finally {
            connector.stop();
            vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void shouldRejectNonAsciiRegistrationTokenBeforeOpeningClients() throws Exception {
        Vertx vertx = Vertx.vertx();
        CanCacheAgentConnector connector = new CanCacheAgentConnector(vertx, properties(1, "gizli-şifre"));
        try {
            assertThrows(IllegalArgumentException.class, connector::start);
        } finally {
            connector.stop();
            vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void metadataCommandShouldAdvertiseRuntimePortsAndEncodeNodeIdentity() throws Exception {
        Vertx vertx = Vertx.vertx();
        try {
            AppProperties properties = metadataProperties();
            CanCacheAgentConnector connector = new CanCacheAgentConnector(vertx, properties);
            connector.localNode = node("cache düğümü <1>");
            connector.replicationServer = new ReplicationServer(null, null, properties, null, vertx) {
                @Override
                public int actualPort() {
                    return 29081;
                }
            };
            connector.runtimeValues = runtimeHttpPort(28081);

            String[] fields = connector.registrationLine("cache-node", 21212, "cache-token").strip().split(" ");
            assertEquals(8, fields.length);
            assertEquals("REGISTER_META", fields[0]);
            assertEquals("cache-node", fields[1]);
            assertEquals("21212", fields[2]);
            assertEquals("cache-token", fields[3]);
            assertEquals("cache düğümü <1>", new String(Base64.getUrlDecoder().decode(fields[4]), StandardCharsets.UTF_8));
            assertEquals("28081", fields[5], "HTTP port must come from the bound runtime value");
            assertEquals("replication-node", fields[6]);
            assertEquals("29081", fields[7], "Replication port must come from the running listener");
        } finally {
            vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void metadataCommandShouldUseUnknownPortsUntilListenersAreAvailable() throws Exception {
        Vertx vertx = Vertx.vertx();
        try {
            AppProperties properties = metadataProperties();
            CanCacheAgentConnector connector = new CanCacheAgentConnector(vertx, properties);
            connector.localNode = node("local-node");
            connector.replicationServer = new ReplicationServer(null, null, properties, null, vertx);
            connector.runtimeValues = runtimeHttpPort(0);

            String command = connector.registrationLine("cache-node", 21212, "");
            assertTrue(command.endsWith(" 0 replication-node 0\n"));
            assertEquals(7, command.strip().split(" ").length, "Tokenless registration has no empty auth field");
        } finally {
            vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void nodeIdsOutsideMetadataLimitsShouldKeepLegacyRegistrationAvailable() throws Exception {
        Vertx vertx = Vertx.vertx();
        try {
            AppProperties properties = metadataProperties();
            CanCacheAgentConnector connector = new CanCacheAgentConnector(vertx, properties);
            connector.replicationServer = new ReplicationServer(null, null, properties, null, vertx);
            connector.runtimeValues = runtimeHttpPort(8081);
            for (String id : new String[]{"x".repeat(129), " ", "bad\nnode"}) {
                connector.localNode = node(id);
                assertEquals("REGISTER cache-node 21212 cache-token\n",
                        connector.registrationLine("cache-node", 21212, "cache-token"));
            }
        } finally {
            vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    @SuppressWarnings("unchecked")
    private static Node<String, String> node(String id) {
        return (Node<String, String>) Proxy.newProxyInstance(Node.class.getClassLoader(), new Class<?>[]{Node.class},
                (proxy, method, args) -> {
                    if (method.getName().equals("id")) return id;
                    throw new UnsupportedOperationException(method.getName());
                });
    }

    private static ValueRegistry runtimeHttpPort(int port) {
        return (ValueRegistry) Proxy.newProxyInstance(ValueRegistry.class.getClassLoader(), new Class<?>[]{ValueRegistry.class},
                (proxy, method, args) -> {
                    assertEquals("getOrDefault", method.getName());
                    assertEquals(HttpServer.HTTP_PORT, args[0]);
                    return port;
                });
    }

    private static AppProperties metadataProperties() {
        AppProperties base = properties(1, "cache-token");
        AppProperties.Replication replication = (AppProperties.Replication) Proxy.newProxyInstance(
                AppProperties.Replication.class.getClassLoader(), new Class<?>[]{AppProperties.Replication.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "advertiseHost" -> "replication-node";
                    case "port" -> 18081;
                    default -> throw new UnsupportedOperationException(method.getName());
                });
        AppProperties.Cluster cluster = (AppProperties.Cluster) Proxy.newProxyInstance(
                AppProperties.Cluster.class.getClassLoader(), new Class<?>[]{AppProperties.Cluster.class},
                (proxy, method, args) -> method.getName().equals("replication")
                        ? replication : method.invoke(base.cluster(), args));
        return (AppProperties) Proxy.newProxyInstance(AppProperties.class.getClassLoader(), new Class<?>[]{AppProperties.class},
                (proxy, method, args) -> method.getName().equals("cluster") ? cluster : method.invoke(base, args));
    }

    private static AppProperties properties(int agentPort, String token) {
        AppProperties.Agent agent = new AppProperties.Agent() {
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
                return agentPort;
            }

            @Override
            public int registrationPort() {
                return agentPort;
            }

            @Override
            public Optional<String> registrationToken() {
                return Optional.ofNullable(token);
            }

            @Override
            public Duration registrationAckTimeout() {
                return Duration.ofSeconds(5);
            }

            @Override
            public String advertisedHost() {
                return "cache-node";
            }

            @Override
            public Duration probeInterval() {
                return Duration.ofSeconds(30);
            }

            @Override
            public Duration connectTimeout() {
                return Duration.ofSeconds(1);
            }

            @Override
            public Duration startupWait() {
                return Duration.ZERO;
            }

            @Override
            public boolean requiredOnStartup() {
                return false;
            }
        };
        AppProperties.Network network = new AppProperties.Network() {
            @Override
            public String host() {
                return "127.0.0.1";
            }

            @Override
            public int port() {
                return 11212;
            }

            @Override
            public int backlog() {
                return 128;
            }

            @Override
            public int eventLoopThreads() {
                return 0;
            }

            @Override
            public int workerThreads() {
                return 1;
            }

            @Override
            public String agreementPackMessage() {
                return "HELLO";
            }
        };
        AppProperties.Cluster cluster = new AppProperties.Cluster() {
            @Override
            public int virtualNodes() {
                return 1;
            }

            @Override
            public int replicationFactor() {
                return 1;
            }

            @Override
            public Optional<List<String>> strictMembers() {
                return Optional.empty();
            }

            @Override
            public AppProperties.Discovery discovery() {
                return null;
            }

            @Override
            public AppProperties.Replication replication() {
                return null;
            }

            @Override
            public AppProperties.Coordination coordination() {
                return null;
            }

            @Override
            public AppProperties.ReadRepair readRepair() {
                return null;
            }

            @Override
            public AppProperties.HintedHandoff hintedHandoff() {
                return null;
            }
        };

        return new AppProperties() {
            @Override
            public Metrics metrics() {
                return null;
            }

            @Override
            public Cache cache() {
                return null;
            }

            @Override
            public Cluster cluster() {
                return cluster;
            }

            @Override
            public Network network() {
                return network;
            }

            @Override
            public Cancache cancache() {
                return null;
            }

            @Override
            public Agent agent() {
                return agent;
            }
        };
    }
}
