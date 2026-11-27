package com.cancache.agent.cluster.coordination;

import com.cancache.agent.cluster.ClusterState;
import com.cancache.agent.cluster.ReplicaRecord;
import com.cancache.agent.codec.StringCodec;
import com.cancache.agent.config.AppProperties;
import com.cancache.agent.constants.NodeProtocol;
import com.cancache.agent.core.CacheEngine;
import com.cancache.agent.core.StoredValueCodec;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.WorkerExecutor;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.net.NetServer;
import io.vertx.core.net.NetSocket;
import org.junit.jupiter.api.Test;

import java.io.DataInputStream;
import java.lang.reflect.Proxy;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class ReplicationServerLimitsTest {
    private static final int MAX_ITEM_BYTES = 64 * 1024;

    @Test
    void oversizedFieldsAreRejectedFromTheirHeadersWithoutWaitingForBodies() throws Exception {
        List<Buffer> headers = List.of(
                Buffer.buffer().appendByte(NodeProtocol.CMD_SET).appendInt(Integer.MAX_VALUE).appendInt(1).appendLong(0),
                Buffer.buffer().appendByte(NodeProtocol.CMD_APPLY).appendInt(1).appendInt(Integer.MAX_VALUE).appendLong(0),
                Buffer.buffer().appendByte(NodeProtocol.CMD_CAS).appendInt(1).appendInt(Integer.MAX_VALUE).appendLong(0).appendLong(1),
                Buffer.buffer().appendByte(NodeProtocol.CMD_COMPARE_VALUE).appendInt(1).appendInt(1).appendInt(Integer.MAX_VALUE).appendLong(0),
                Buffer.buffer().appendByte(NodeProtocol.CMD_GET).appendInt(Integer.MAX_VALUE),
                Buffer.buffer().appendByte(NodeProtocol.CMD_DELETE).appendInt(Integer.MAX_VALUE),
                Buffer.buffer().appendByte(NodeProtocol.CMD_JOIN).appendInt(Integer.MAX_VALUE));
        try (Fixture fixture = new Fixture()) {
            fixture.engine.set("untouched", "value");
            for (Buffer header : headers) {
                try (Socket socket = fixture.socket()) {
                    socket.getOutputStream().write(header.getBytes());
                    assertEquals(-1, socket.getInputStream().read(), "Must reject command " + (char) header.getByte(0));
                }
            }
            assertEquals("value", fixture.engine.get("untouched"));
        }
    }

    @Test
    void maximumItemIncludingBothEncodingEnvelopesCanBeReplicatedAndCompared() throws Exception {
        byte[] payload = new byte[MAX_ITEM_BYTES];
        Arrays.fill(payload, (byte) 0xa5);
        String stored = StoredValueCodec.encode(new StoredValueCodec.StoredValue(payload, 42, 7, 0));
        String first = new ReplicaRecord(10, "12345678-1234-1234-1234-123456789abc", 0, stored).encode();
        String second = new ReplicaRecord(11, "12345678-1234-1234-1234-123456789abc", 0, stored).encode();
        assertTrue(first.length() > MAX_ITEM_BYTES);
        try (Fixture fixture = new Fixture(); Socket socket = fixture.socket()) {
            DataInputStream input = new DataInputStream(socket.getInputStream());
            byte[] key = "large".getBytes(StandardCharsets.UTF_8);
            byte[] firstBytes = first.getBytes(StandardCharsets.UTF_8);
            byte[] secondBytes = second.getBytes(StandardCharsets.UTF_8);
            socket.getOutputStream().write(Buffer.buffer().appendByte(NodeProtocol.CMD_APPLY)
                    .appendInt(key.length).appendInt(firstBytes.length).appendLong(0)
                    .appendBytes(key).appendBytes(firstBytes).getBytes());
            assertEquals(NodeProtocol.RESP_TRUE, input.readByte());
            socket.getOutputStream().write(Buffer.buffer().appendByte(NodeProtocol.CMD_COMPARE_VALUE)
                    .appendInt(key.length).appendInt(secondBytes.length).appendInt(firstBytes.length).appendLong(0)
                    .appendBytes(key).appendBytes(firstBytes).appendBytes(secondBytes).getBytes());
            assertEquals(NodeProtocol.RESP_TRUE, input.readByte());
            socket.getOutputStream().write(Buffer.buffer().appendByte(NodeProtocol.CMD_GET)
                    .appendInt(key.length).appendBytes(key).getBytes());
            assertEquals(NodeProtocol.RESP_HIT, input.readByte());
            assertEquals(secondBytes.length, input.readInt());
            assertArrayEquals(secondBytes, input.readNBytes(secondBytes.length));
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void aSlowStreamWriteMustFinishBeforeTheNextChunkAndPipelinedCommand() throws Exception {
        Vertx vertx = Vertx.vertx();
        WorkerExecutor workers = vertx.createSharedWorkerExecutor("replication-stream-backpressure-test", 2);
        CacheEngine<String, String> engine = CacheEngine.builder(StringCodec.UTF8, StringCodec.UTF8)
                .segments(2).maxCapacity(32).vertx(vertx).build();
        Map<String, String> expected = Map.of("first", "value-one", "second", "value-two", "third", "value-three");
        expected.forEach(engine::set);
        Promise<Void> firstWrite = Promise.promise();
        CountDownLatch firstStarted = new CountDownLatch(1);
        CountDownLatch secondStarted = new CountDownLatch(1);
        CountDownLatch completed = new CountDownLatch(1);
        List<Buffer> writes = new CopyOnWriteArrayList<>();
        AtomicReference<Handler<Buffer>> dataHandler = new AtomicReference<>();
        AtomicReference<Handler<Void>> closeHandler = new AtomicReference<>();
        AtomicReference<Handler<NetSocket>> connectHandler = new AtomicReference<>();
        NetSocket socket = (NetSocket) Proxy.newProxyInstance(NetSocket.class.getClassLoader(),
                new Class<?>[]{NetSocket.class}, (proxy, method, args) -> switch (method.getName()) {
                    case "handler" -> { dataHandler.set((Handler<Buffer>) args[0]); yield proxy; }
                    case "closeHandler" -> { closeHandler.set((Handler<Void>) args[0]); yield proxy; }
                    case "exceptionHandler", "pause", "resume" -> proxy;
                    case "write" -> {
                        writes.add(((Buffer) args[0]).copy());
                        int count = writes.size();
                        if (count == 1) { firstStarted.countDown(); yield firstWrite.future(); }
                        if (count == 2) secondStarted.countDown();
                        if (count == 5) completed.countDown();
                        yield Future.succeededFuture();
                    }
                    case "close" -> {
                        if (closeHandler.get() != null) closeHandler.get().handle(null);
                        yield Future.succeededFuture();
                    }
                    default -> throw new UnsupportedOperationException(method.getName());
                });
        NetServer netServer = (NetServer) Proxy.newProxyInstance(NetServer.class.getClassLoader(),
                new Class<?>[]{NetServer.class}, (proxy, method, args) -> switch (method.getName()) {
                    case "connectHandler" -> { connectHandler.set((Handler<NetSocket>) args[0]); yield proxy; }
                    case "listen" -> Future.succeededFuture(proxy);
                    case "actualPort" -> 12345;
                    case "close" -> Future.succeededFuture();
                    default -> throw new UnsupportedOperationException(method.getName());
                });
        Vertx listenerVertx = (Vertx) Proxy.newProxyInstance(Vertx.class.getClassLoader(),
                new Class<?>[]{Vertx.class}, (proxy, method, args) -> {
                    if (method.getName().equals("createNetServer")) return netServer;
                    throw new UnsupportedOperationException(method.getName());
                });
        ReplicationServer server = new ReplicationServer(engine, new ClusterState("test", null), config(), workers, listenerVertx);
        try {
            server.start();
            connectHandler.get().handle(socket);
            dataHandler.get().handle(Buffer.buffer().appendByte(NodeProtocol.CMD_STREAM).appendByte(NodeProtocol.CMD_DIGEST));
            assertTrue(firstStarted.await(5, TimeUnit.SECONDS));
            assertFalse(secondStarted.await(150, TimeUnit.MILLISECONDS), "A stalled write must stop snapshot production");
            firstWrite.complete();
            assertTrue(completed.await(5, TimeUnit.SECONDS));
            assertEquals(5, writes.size());
            Map<String, String> received = new HashMap<>();
            for (Buffer chunk : writes.subList(0, 3)) {
                assertEquals(NodeProtocol.STREAM_CHUNK_MARKER, chunk.getByte(0));
                int keyLength = chunk.getInt(1);
                int valueLength = chunk.getInt(5);
                received.put(chunk.getString(17, 17 + keyLength),
                        chunk.getString(17 + keyLength, 17 + keyLength + valueLength));
            }
            assertEquals(expected, received);
            assertEquals(1, writes.get(3).length());
            assertEquals(NodeProtocol.STREAM_END_MARKER, writes.get(3).getByte(0));
            assertEquals(engine.fingerprint(), writes.get(4).getLong(0));
        } finally {
            firstWrite.tryComplete();
            server.close();
            workers.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
            engine.close();
            vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    private static AppProperties config() {
        AppProperties.Replication replication = config(AppProperties.Replication.class, Map.of(
                "bindHost", "127.0.0.1", "advertiseHost", "127.0.0.1", "port", 0, "connectTimeoutMillis", 1000));
        AppProperties.Cluster cluster = config(AppProperties.Cluster.class, Map.of("replication", replication));
        AppProperties.Cancache cancache = config(AppProperties.Cancache.class, Map.of("maxItemSizeBytes", MAX_ITEM_BYTES));
        return config(AppProperties.class, Map.of("cluster", cluster, "cancache", cancache));
    }

    private static <T> T config(Class<T> type, Map<String, Object> values) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, (proxy, method, args) -> {
            if (!values.containsKey(method.getName())) throw new UnsupportedOperationException(method.getName());
            return values.get(method.getName());
        }));
    }

    private static final class Fixture implements AutoCloseable {
        final Vertx vertx = Vertx.vertx();
        final WorkerExecutor workers = vertx.createSharedWorkerExecutor("replication-limit-test", 2);
        final CacheEngine<String, String> engine = CacheEngine.builder(StringCodec.UTF8, StringCodec.UTF8)
                .segments(2).maxCapacity(32).vertx(vertx).build();
        final ReplicationServer server = new ReplicationServer(engine, new ClusterState("test", null), config(), workers, vertx);

        Fixture() { server.start(); }

        Socket socket() throws Exception {
            Socket socket = new Socket("127.0.0.1", server.actualPort());
            socket.setSoTimeout(5000);
            return socket;
        }

        @Override
        public void close() throws Exception {
            server.close();
            workers.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
            engine.close();
            vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }
}
