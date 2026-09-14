package com.cancache.agent.net;

import com.cancache.agent.cluster.*;
import com.cancache.agent.codec.StringCodec;
import com.cancache.agent.config.AppConfig;
import com.cancache.agent.config.AppProperties;
import com.cancache.agent.core.CacheEngine;
import io.vertx.core.Vertx;
import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.lang.reflect.Proxy;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import static org.junit.jupiter.api.Assertions.*;

class CanCachedServerConsistencyTest {
    @Test
    void emptyValueArithmeticKeepsPipelinedConnectionUsableAndHonorsNoreply() throws Exception {
        Vertx vertx = Vertx.vertx();
        try (var engine = CacheEngine.builder(StringCodec.UTF8, StringCodec.UTF8).vertx(vertx).build()) {
            AppProperties config = config();
            Node<String, String> local = new AppConfig(config).localNode(engine);
            var ring = new ConsistentHashRing<Node<String, String>>(Arrays::hashCode, 16);
            ring.addNode(local, local.id().getBytes(StandardCharsets.UTF_8));
            try (var cluster = new ClusterClient(ring, 1, StringCodec.UTF8, new HintedHandoffService(null));
                 var server = new CanCachedServer(vertx, cluster, config, engine)) {
                server.start();
                try (var client = new Client(server.port())) {
                    assertEquals("STORED", client.line("set empty 0 0 0\r\n\r\n"
                            + "incr empty 1\r\nincr empty 1 noreply\r\nversion\r\nquit\r\n"));
                    assertEquals("CLIENT_ERROR cannot increment or decrement non-numeric value", client.input.readLine());
                    assertTrue(client.input.readLine().startsWith("VERSION "));
                    assertNull(client.input.readLine());
                }
            }
        } finally { vertx.close().toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS); }
    }

    @Test
    void separateEntryServersRejectTokensFromBeforeAnotherServersWrite() throws Exception {
        Vertx vertx = Vertx.vertx();
        try (var engine = CacheEngine.builder(StringCodec.UTF8, StringCodec.UTF8).vertx(vertx).build()) {
            AppProperties config = config();
            Node<String, String> local = new AppConfig(config).localNode(engine);
            var ring = new ConsistentHashRing<Node<String, String>>(Arrays::hashCode, 16);
            ring.addNode(local, local.id().getBytes(StandardCharsets.UTF_8));
            try (var cluster = new ClusterClient(ring, 1, StringCodec.UTF8, new HintedHandoffService(null));
                 var first = new CanCachedServer(vertx, cluster, config, engine);
                 var second = new CanCachedServer(vertx, cluster, config, engine)) {
                first.start();
                second.start();
                try (var a = new Client(first.port()); var b = new Client(second.port())) {
                    assertEquals("STORED", a.line("set key 0 0 1\r\na\r\n"));
                    long token = a.token("key");
                    assertEquals("STORED", b.line("set key 0 0 1\r\nb\r\n"));
                    long newerToken = b.token("key");
                    assertNotEquals(token, newerToken);
                    assertEquals("EXISTS", a.line("cas key 0 0 1 " + token + "\r\nc\r\n"));
                    assertEquals("STORED", a.line("cas key 0 0 1 " + newerToken + "\r\nc\r\n"));
                    // An already expired ADD must still respect the existence condition.
                    assertEquals("NOT_STORED", b.line("add key 0 -1 1\r\nx\r\n"));
                    assertNotEquals(0, a.token("key"));
                }
            }
        } finally { vertx.close().toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS); }
    }

    private static AppProperties config() {
        return proxy(AppProperties.class, Map.of(
                "network", proxy(AppProperties.Network.class, Map.of("host", "127.0.0.1", "port", 0, "backlog", 128)),
                "cancache", proxy(AppProperties.Cancache.class, Map.of("maxItemSizeBytes", 1048576, "maxCasRetries", 16)),
                "cluster", proxy(AppProperties.Cluster.class, Map.of(
                        "discovery", proxy(AppProperties.Discovery.class, Map.of("nodeId", Optional.of("test-node"))),
                        "replication", proxy(AppProperties.Replication.class, Map.of())))));
    }

    private static <T> T proxy(Class<T> type, Map<String, Object> values) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type},
                (instance, method, arguments) -> values.get(method.getName())));
    }

    private static class Client implements AutoCloseable {
        private final Socket socket;
        private final BufferedReader input;
        Client(int port) throws Exception {
            socket = new Socket("127.0.0.1", port);
            socket.setSoTimeout(5000);
            input = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.US_ASCII));
        }
        String line(String command) throws Exception {
            socket.getOutputStream().write(command.getBytes(StandardCharsets.US_ASCII));
            return input.readLine();
        }
        long token(String key) throws Exception {
            String header = line("gets " + key + "\r\n");
            assertTrue(header.startsWith("VALUE "), header);
            long token = Long.parseLong(header.split(" ")[4]);
            assertNotNull(input.readLine());
            assertEquals("END", input.readLine());
            return token;
        }
        public void close() throws Exception { socket.close(); }
    }
}
