package com.cancache.agent.cluster.coordination;

import com.cancache.agent.cluster.ClusterState;
import com.cancache.agent.cluster.ConsistentHashRing;
import com.cancache.agent.cluster.HintedHandoffService;
import com.cancache.agent.cluster.Node;
import com.cancache.agent.codec.StringCodec;
import com.cancache.agent.config.AppProperties;
import com.cancache.agent.constants.NodeProtocol;
import com.cancache.agent.core.CacheEngine;
import io.quarkus.runtime.configuration.DurationConverter;
import io.smallrye.config.SmallRyeConfigBuilder;
import io.vertx.core.Vertx;
import org.junit.jupiter.api.Test;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class CoordinationBootstrapTest {
    @Test
    void truncatedSnapshotIsRetriedOnTheNextHeartbeatAndCompletedSnapshotIsNotRepeated() throws Exception {
        verifySnapshotRetry(false);
    }

    @Test
    void oversizedSnapshotFieldIsRejectedBeforeReceivingItsPayloadAndCanBeRetried() throws Exception {
        verifySnapshotRetry(true);
    }

    private void verifySnapshotRetry(boolean oversizedField) throws Exception {
        AppProperties properties = new SmallRyeConfigBuilder()
                .withMapping(AppProperties.class)
                .withConverter(Duration.class, 100, new DurationConverter())
                .withDefaultValue("app.cluster.replication-factor", "2")
                .withDefaultValue("app.cluster.replication.connect-timeout-millis", "500")
                .withDefaultValue("app.agent.advertised-host", "127.0.0.1")
                .build().getConfigMapping(AppProperties.class);
        Vertx vertx = Vertx.vertx();
        CacheEngine<String, String> engine = CacheEngine.builder(StringCodec.UTF8, StringCodec.UTF8)
                .segments(1).maxCapacity(16).vertx(vertx).build();
        Node<String, String> local = new Node<>() {
            public String id() { return "local"; }
            public boolean set(String key, String value, Duration ttl) { return engine.set(key, value, ttl); }
            public String get(String key) { return engine.get(key); }
            public boolean delete(String key) { return engine.delete(key); }
            public boolean compareAndSwap(String key, String value, long expectedCas, Duration ttl) { return false; }
            public void clear() { engine.clear(); }
        };
        ConsistentHashRing<Node<String, String>> ring = new ConsistentHashRing<>(Arrays::hashCode, 16);
        ring.addNode(local, local.id().getBytes(StandardCharsets.UTF_8));
        CoordinationService service = new CoordinationService(ring, local, new ClusterState("local", null),
                new HintedHandoffService(null), engine, properties, vertx, null);
        AtomicInteger streams = new AtomicInteger();
        CompletableFuture<Void> peerFinished = new CompletableFuture<>();
        try (ServerSocket peer = new ServerSocket(0)) {
            peer.setSoTimeout(3_000);
            Thread peerThread = Thread.startVirtualThread(() -> {
                try {
                    try (Socket socket = peer.accept()) {
                        socket.setSoTimeout(3_000);
                        var input = new DataInputStream(socket.getInputStream());
                        var output = new DataOutputStream(socket.getOutputStream());
                        assertEquals(NodeProtocol.CMD_JOIN, input.readByte());
                        input.readNBytes(input.readInt());
                        input.readLong();
                        byte[] id = "remote".getBytes(StandardCharsets.UTF_8);
                        output.writeByte(NodeProtocol.RESP_ACCEPT);
                        output.writeInt(id.length);
                        output.write(id);
                        output.writeLong(100);
                        output.flush();
                        assertEquals(NodeProtocol.CMD_STREAM, input.readByte());
                        streams.incrementAndGet();
                        writeEntry(output, "first", "one");
                        output.flush();
                        if (oversizedField) {
                            output.writeByte(NodeProtocol.STREAM_CHUNK_MARKER);
                            output.writeInt(1);
                            output.writeInt(Integer.MAX_VALUE);
                            output.writeLong(0);
                            output.flush();
                            assertEquals(-1, input.read(), "oversized header must close without a payload");
                        }
                        // Drop the connection before the end marker and second entry.
                    }
                    try (Socket socket = peer.accept()) {
                        socket.setSoTimeout(3_000);
                        var input = new DataInputStream(socket.getInputStream());
                        var output = new DataOutputStream(socket.getOutputStream());
                        assertEquals(NodeProtocol.CMD_STREAM, input.readByte());
                        streams.incrementAndGet();
                        writeEntry(output, "first", "one");
                        writeEntry(output, "second", "two");
                        output.writeByte(NodeProtocol.STREAM_END_MARKER);
                        output.flush();
                    }
                    peerFinished.complete(null);
                } catch (Throwable error) {
                    peerFinished.completeExceptionally(error);
                }
            });
            try {
                // Exercise membership directly, avoiding multicast interfaces and periodic timers.
                field(service, "running").set(service, true);
                Method heartbeat = CoordinationService.class.getDeclaredMethod("processMembershipPacket",
                        String.class, String.class, int.class, long.class);
                heartbeat.setAccessible(true);
                heartbeat.invoke(service, "remote", "127.0.0.1", peer.getLocalPort(), 100L);
                assertEquals("one", engine.get("first"));
                assertNull(engine.get("second"));
                Object member = ((Map<?, ?>) field(service, "members").get(service)).get("remote");
                assertFalse(field(member, "bootstrapped").getBoolean(member));

                heartbeat.invoke(service, "remote", "127.0.0.1", peer.getLocalPort(), 100L);
                peerFinished.get(2, TimeUnit.SECONDS);
                assertEquals("two", engine.get("second"));
                assertTrue(field(member, "bootstrapped").getBoolean(member));

                heartbeat.invoke(service, "remote", "127.0.0.1", peer.getLocalPort(), 100L);
                assertEquals(2, streams.get());
            } finally {
                peer.close();
                peerThread.join(4_000);
            }
        } finally {
            service.close();
            engine.close();
            vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    private static Field field(Object instance, String name) throws Exception {
        Field field = instance.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field;
    }

    private static void writeEntry(DataOutputStream output, String key, String value) throws Exception {
        byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
        byte[] valueBytes = value.getBytes(StandardCharsets.UTF_8);
        output.writeByte(NodeProtocol.STREAM_CHUNK_MARKER);
        output.writeInt(keyBytes.length);
        output.writeInt(valueBytes.length);
        output.writeLong(0);
        output.write(keyBytes);
        output.write(valueBytes);
    }
}
