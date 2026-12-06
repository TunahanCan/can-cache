package com.cancache.agent.cluster.coordination;

import com.cancache.agent.cluster.ClusterState;
import com.cancache.agent.cluster.FlushState;
import com.cancache.agent.cluster.ReplicaRecord;
import com.cancache.agent.codec.StringCodec;
import com.cancache.agent.config.AppProperties;
import com.cancache.agent.constants.NodeProtocol;
import com.cancache.agent.core.CacheEngine;
import io.vertx.core.Vertx;
import io.vertx.core.WorkerExecutor;
import io.vertx.core.buffer.Buffer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Map;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ConditionalReplicationTest {
    private Vertx vertx;
    private WorkerExecutor workers;
    private CacheEngine<String, String> engine;
    private ReplicationServer server;
    private RemoteNode remote;

    @BeforeEach
    void start() {
        vertx = Vertx.vertx();
        workers = vertx.createSharedWorkerExecutor("conditional-replication-test", 8);
        engine = CacheEngine.builder(StringCodec.UTF8, StringCodec.UTF8)
                .segments(2).maxCapacity(64).vertx(vertx).build();
        AppProperties.Replication replication = config(AppProperties.Replication.class, Map.of(
                "bindHost", "127.0.0.1", "advertiseHost", "127.0.0.1", "port", 0,
                "connectTimeoutMillis", 1000));
        AppProperties.Cluster cluster = config(AppProperties.Cluster.class, Map.of("replication", replication));
        AppProperties.Cancache cancache = config(AppProperties.Cancache.class, Map.of("maxItemSizeBytes", 1048576));
        AppProperties properties = config(AppProperties.class, Map.of("cluster", cluster, "cancache", cancache));
        server = new ReplicationServer(engine, new ClusterState("test-node", null), properties, workers, vertx);
        server.start();
        remote = new RemoteNode("test-node", "127.0.0.1", server.actualPort(), 1000, vertx, 8, 32);
    }

    @AfterEach
    void stop() {
        if (remote != null) remote.close();
        if (server != null) server.close();
        if (engine != null) engine.close();
        if (workers != null) workers.close().toCompletionStage().toCompletableFuture().join();
        if (vertx != null) vertx.close().toCompletionStage().toCompletableFuture().join();
    }

    @Test
    void remoteFlushFencesPriorRecordsAndAllowsNewGeneration() {
        String old = ReplicaRecord.create("old", null, 0).encode();
        assertTrue(remote.apply("key", old, null));
        var flush = new FlushState().schedule(0);

        remote.installFlush(flush);

        assertNull(remote.get("key"));
        assertFalse(remote.apply("key", old, null));
        String current = ReplicaRecord.create("current", null, 0, flush.active()).encode();
        assertTrue(remote.compareAndSet("key", null, current, null));
        assertEquals(current, remote.get("key"));
        assertEquals(1, engine.liveItemCount());
    }

    @Test
    void expiredLegacyCasLeavesExistingValueIntact() {
        assertTrue(remote.set("key", "current", null));
        assertFalse(remote.compareAndSwap("key", "replacement", 0, Duration.ofNanos(1)));
        assertEquals("current", remote.get("key"));
    }

    @Test
    void applyRejectsOlderRecordsAndPreservesTombstonesOverTheNetwork() {
        String old = new ReplicaRecord(10, "a", 0, "old").encode();
        String current = new ReplicaRecord(20, "a", 0, "new").encode();
        String deleted = new ReplicaRecord(30, "a", 0, null).encode();

        assertTrue(remote.apply("key", current, null));
        assertFalse(remote.apply("key", old, null));
        assertTrue(remote.apply("key", current, null));
        assertEquals(current, remote.get("key"));
        assertTrue(remote.apply("key", deleted, null));
        assertFalse(remote.apply("key", current, null));
        assertFalse(remote.apply("key", "legacy", null));
        assertEquals(deleted, remote.get("key"));
        assertTrue(remote.set("key", "legacy", null));
        assertEquals("legacy", remote.get("key"));
    }

    @Test
    void exactValueCasDistinguishesMissingEmptyAndUnicodeValues() {
        assertTrue(remote.compareAndSet("anahtar-ç", null, "", null));
        assertFalse(remote.compareAndSet("anahtar-ç", null, "wrong", null));
        assertTrue(remote.compareAndSet("anahtar-ç", "", "değer-ğ", null));
        assertFalse(remote.compareAndSet("anahtar-ç", "wrong", "wrong", null));
        assertTrue(remote.compareAndSet("anahtar-ç", "değer-ğ", "done", null));
        assertEquals("done", remote.get("anahtar-ç"));
    }

    @Test
    void concurrentMissingValueCasAdmitsOnlyOneWriter() throws Exception {
        CountDownLatch start = new CountDownLatch(1);
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            ArrayList<Future<Boolean>> attempts = new ArrayList<>();
            for (int i = 0; i < 16; i++) {
                String value = "writer-" + i;
                attempts.add(executor.submit(() -> {
                    start.await();
                    return remote.compareAndSet("contended", null, value, null);
                }));
            }
            start.countDown();
            int admitted = 0;
            for (Future<Boolean> attempt : attempts) {
                if (attempt.get(10, TimeUnit.SECONDS)) admitted++;
            }
            assertEquals(1, admitted);
            assertTrue(remote.get("contended").startsWith("writer-"));
        }
    }

    @Test
    void fragmentedCommandsRetainDecoderStateAndDoNotConsumeTheNextCommand() throws Exception {
        String key = "parçalı";
        String initial = new ReplicaRecord(10, "a", 0, "başlangıç").encode();
        String update = new ReplicaRecord(20, "a", 0, "son").encode();
        try (Socket socket = socket()) {
            Buffer frames = applyFrame(key, initial, 0)
                    .appendBuffer(compareFrame(key, initial, update, 0));
            byte[] bytes = frames.getBytes();
            for (byte value : bytes) {
                socket.getOutputStream().write(value);
                socket.getOutputStream().flush();
                Thread.sleep(1);
            }
            assertEquals(NodeProtocol.RESP_TRUE, socket.getInputStream().read());
            assertEquals(NodeProtocol.RESP_TRUE, socket.getInputStream().read());
            assertEquals(update, remote.get(key));
        }
    }

    @Test
    void expiredConditionalCommandsCannotDeleteTheCurrentValue() throws Exception {
        String current = new ReplicaRecord(20, "a", 0, "new").encode();
        assertTrue(remote.apply("key", current, null));
        try (Socket socket = socket()) {
            socket.getOutputStream().write(applyFrame("key", "expired", 1)
                    .appendBuffer(compareFrame("key", "wrong", "expired", 1)).getBytes());
            assertEquals(NodeProtocol.RESP_FALSE, socket.getInputStream().read());
            assertEquals(NodeProtocol.RESP_FALSE, socket.getInputStream().read());
            assertEquals(current, remote.get("key"));
        }
    }

    @Test
    void invalidExpectedLengthClosesTheConnectionWithoutMutation() throws Exception {
        assertTrue(remote.set("key", "current", null));
        try (Socket socket = socket()) {
            socket.getOutputStream().write(Buffer.buffer()
                    .appendByte(NodeProtocol.CMD_COMPARE_VALUE)
                    .appendInt(3).appendInt(3).appendInt(-2).appendLong(0).getBytes());
            assertEquals(-1, socket.getInputStream().read());
            assertEquals("current", remote.get("key"));
        }
    }

    private Socket socket() throws Exception {
        Socket socket = new Socket("127.0.0.1", server.actualPort());
        socket.setSoTimeout(5_000);
        socket.setTcpNoDelay(true);
        return socket;
    }

    private static Buffer applyFrame(String key, String value, long expireAt) {
        byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
        byte[] valueBytes = value.getBytes(StandardCharsets.UTF_8);
        return Buffer.buffer().appendByte(NodeProtocol.CMD_APPLY)
                .appendInt(keyBytes.length).appendInt(valueBytes.length).appendLong(expireAt)
                .appendBytes(keyBytes).appendBytes(valueBytes);
    }

    private static Buffer compareFrame(String key, String expected, String value, long expireAt) {
        byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
        byte[] expectedBytes = expected.getBytes(StandardCharsets.UTF_8);
        byte[] valueBytes = value.getBytes(StandardCharsets.UTF_8);
        return Buffer.buffer().appendByte(NodeProtocol.CMD_COMPARE_VALUE)
                .appendInt(keyBytes.length).appendInt(valueBytes.length).appendInt(expectedBytes.length)
                .appendLong(expireAt).appendBytes(keyBytes).appendBytes(expectedBytes).appendBytes(valueBytes);
    }

    private static <T> T config(Class<T> type, Map<String, Object> values) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type},
                (proxy, method, args) -> {
                    if (!values.containsKey(method.getName())) {
                        throw new UnsupportedOperationException(method.getName());
                    }
                    return values.get(method.getName());
                }));
    }
}
