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
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import static org.junit.jupiter.api.Assertions.*;

class CanCachedServerConsistencyTest {
    @Test
    void handoffOverloadReturnsProtocolErrorsAndPreservesPipelineAndNoreply() throws Exception {
        Vertx vertx = Vertx.vertx();
        try (var engine = CacheEngine.builder(StringCodec.UTF8, StringCodec.UTF8).vertx(vertx).build()) {
            AppProperties config = config();
            Node<String, String> local = new AppConfig(config).localNode(engine);
            Node<String, String> offline = new Node<>() {
                public String id() { return "offline"; }
                public String get(String key) { return null; }
                public boolean set(String key, String value, Duration ttl) { throw new IllegalStateException("offline"); }
                public boolean delete(String key) { throw new IllegalStateException("offline"); }
                public boolean compareAndSwap(String key, String value, long cas, Duration ttl) {
                    throw new IllegalStateException("offline");
                }
                public void clear() { throw new IllegalStateException("offline"); }
            };
            // Keep the reachable node primary so conditional mutations commit
            // there before encountering the full handoff for the offline replica.
            var ring = new ConsistentHashRing<Node<String, String>>(
                    bytes -> new String(bytes, StandardCharsets.UTF_8).startsWith("offline") ? 200 : 100, 1);
            ring.addNode(local, local.id().getBytes(StandardCharsets.UTF_8));
            ring.addNode(offline, offline.id().getBytes(StandardCharsets.UTF_8));
            var handoff = new HintedHandoffService(null, new HintedHandoffService.Settings(
                    1, 1, 4096, 4096, 1, Duration.ofHours(1)));
            handoff.recordSet(offline.id(), "previously-accepted", "retained", null);
            try (var cluster = new ClusterClient(ring, 2, StringCodec.UTF8, handoff);
                 var server = new CanCachedServer(vertx, cluster, config, engine)) {
                server.start();
                try (var client = new Client(server.port())) {
                    String error = "SERVER_ERROR hinted handoff capacity exceeded";
                    assertEquals(error, client.line("set key 0 0 1\r\n1\r\n"
                            + "incr key 1\r\ndecr key 1\r\ntouch key 60\r\ndelete key\r\n"
                            + "set silent 0 0 1 noreply\r\nx\r\ndelete silent noreply\r\nversion\r\nquit\r\n"));
                    for (int i = 0; i < 4; i++) assertEquals(error, client.input.readLine());
                    assertTrue(client.input.readLine().startsWith("VERSION "));
                    assertNull(client.input.readLine());
                    assertEquals(1, handoff.pendingFor(offline.id()));
                }
            }
        } finally { vertx.close().toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS); }
    }

    @Test
    void maximumLengthCommandAcceptsAFragmentedCrlf() throws Exception {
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
                    String command = "version" + " ".repeat(65_536 - "version".length());
                    client.socket.getOutputStream().write((command + "\r").getBytes(StandardCharsets.US_ASCII));
                    client.socket.setSoTimeout(250);
                    assertThrows(SocketTimeoutException.class, client.input::readLine,
                            "A trailing CR at the byte limit must wait for LF without rejecting the command");
                    client.socket.setSoTimeout(5_000);
                    assertTrue(client.line("\nquit\r\n").startsWith("VERSION "));
                    assertNull(client.input.readLine());
                }
            }
        } finally { vertx.close().toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS); }
    }

    @Test
    void unterminatedOversizedCommandIsRejectedBeforeBufferingMoreInput() throws Exception {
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
                    assertEquals("CLIENT_ERROR command line too long", client.line("x".repeat(65_537)));
                    assertNull(client.input.readLine());
                }
            }
        } finally { vertx.close().toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS); }
    }

    @Test
    void oversizedStorageClosesTheConnectionAfterOneError() throws Exception {
        Vertx vertx = Vertx.vertx();
        try (var engine = CacheEngine.builder(StringCodec.UTF8, StringCodec.UTF8).vertx(vertx).build()) {
            AppProperties config = config(16);
            Node<String, String> local = new AppConfig(config).localNode(engine);
            var ring = new ConsistentHashRing<Node<String, String>>(Arrays::hashCode, 16);
            ring.addNode(local, local.id().getBytes(StandardCharsets.UTF_8));
            try (var cluster = new ClusterClient(ring, 1, StringCodec.UTF8, new HintedHandoffService(null));
                 var server = new CanCachedServer(vertx, cluster, config, engine)) {
                server.start();
                try (var client = new Client(server.port())) {
                    String body = "x".repeat(17);
                    assertEquals("CLIENT_ERROR bad data chunk", client.line("set oversized 0 0 17\r\n" + body + "\r\n"));
                    assertNull(client.input.readLine());
                    assertNull(cluster.get("oversized"));
                }
            }
        } finally { vertx.close().toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS); }
    }

    @Test
    void currItemsCountsLocalLiveValuesAcrossEntryServersAndExpiresMarkers() throws Exception {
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
                    assertEquals("STORED", a.line("set shared 0 0 1\r\nx\r\n"));
                    assertEquals(1, b.currItems());
                    for (int i = 0; i < 3; i++) {
                        assertEquals("STORED", a.line("set shared 0 -1 1\r\nx\r\n"));
                    }
                    assertEquals(0, a.currItems());
                    assertEquals(0, b.currItems());
                }
            }
        } finally { vertx.close().toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS); }
    }

    @Test
    void shutdownDrainsAnAcceptedCommandAndItsReply() throws Exception {
        Vertx vertx = Vertx.vertx();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        try (var engine = CacheEngine.builder(StringCodec.UTF8, StringCodec.UTF8).vertx(vertx).build()) {
            AppProperties config = config();
            Node<String, String> pausedRead = new Node<>() {
                public String id() { return "paused-read"; }
                public String get(String key) {
                    entered.countDown();
                    try {
                        if (!release.await(5, TimeUnit.SECONDS)) throw new IllegalStateException("Read timed out");
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException(e);
                    }
                    return null;
                }
                public boolean set(String key, String value, Duration ttl) { throw new UnsupportedOperationException(); }
                public boolean delete(String key) { throw new UnsupportedOperationException(); }
                public boolean compareAndSwap(String key, String value, long cas, Duration ttl) {
                    throw new UnsupportedOperationException();
                }
                public void clear() { throw new UnsupportedOperationException(); }
            };
            var ring = new ConsistentHashRing<Node<String, String>>(Arrays::hashCode, 16);
            ring.addNode(pausedRead, pausedRead.id().getBytes(StandardCharsets.UTF_8));
            try (var cluster = new ClusterClient(ring, 1, StringCodec.UTF8, new HintedHandoffService(null));
                 var server = new CanCachedServer(vertx, cluster, config, engine)) {
                server.start();
                try (var inFlight = new Client(server.port()); var idle = new Client(server.port())) {
                    assertTrue(idle.line("version\r\n").startsWith("VERSION "));
                    inFlight.socket.getOutputStream().write("get pending\r\n".getBytes(StandardCharsets.US_ASCII));
                    assertTrue(entered.await(2, TimeUnit.SECONDS));
                    var closing = CompletableFuture.runAsync(server::close);
                    try {
                        assertNull(idle.input.readLine());
                        assertFalse(closing.isDone());
                    } finally {
                        release.countDown();
                    }
                    assertEquals("END", inFlight.input.readLine());
                    assertNull(inFlight.input.readLine());
                    closing.get(5, TimeUnit.SECONDS);
                }
            }
        } finally {
            release.countDown();
            vertx.close().toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
        }
    }

    @Test
    void largePipelinedResponsesReachASlowReaderInOrderBeforeQuit() throws Exception {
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
                    client.socket.setReceiveBufferSize(64 * 1024);
                    String value = "0123456789abcdef".repeat(16 * 1024);
                    assertEquals("STORED", client.line("set large 0 0 " + value.length() + "\r\n" + value + "\r\n"));
                    assertEquals("VALUE large 0 " + value.length(),
                            client.line("get large\r\nget large\r\nget large\r\nquit\r\n"));
                    for (int response = 0; response < 3; response++) {
                        if (response > 0) {
                            assertEquals("VALUE large 0 " + value.length(), client.input.readLine());
                        }
                        assertEquals(value, client.input.readLine());
                        assertEquals("END", client.input.readLine());
                    }
                    assertNull(client.input.readLine());
                }
            }
        } finally { vertx.close().toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS); }
    }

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
        return config(1048576);
    }

    private static AppProperties config(int maxItemSize) {
        return proxy(AppProperties.class, Map.of(
                "network", proxy(AppProperties.Network.class, Map.of("host", "127.0.0.1", "port", 0, "backlog", 128, "workerThreads", 4)),
                "cancache", proxy(AppProperties.Cancache.class, Map.of("maxItemSizeBytes", maxItemSize, "maxCasRetries", 16)),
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
        long currItems() throws Exception {
            String line = line("stats\r\n");
            long result = -1;
            while (line != null && !line.equals("END")) {
                if (line.startsWith("STAT curr_items ")) result = Long.parseLong(line.substring("STAT curr_items ".length()));
                line = input.readLine();
            }
            assertEquals("END", line);
            assertTrue(result >= 0);
            return result;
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
