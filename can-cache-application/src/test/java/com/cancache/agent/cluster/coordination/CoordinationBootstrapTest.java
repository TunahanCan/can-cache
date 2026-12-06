package com.cancache.agent.cluster.coordination;

import com.cancache.agent.cluster.ClusterState;
import com.cancache.agent.cluster.ConsistentHashRing;
import com.cancache.agent.cluster.FlushState;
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
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class CoordinationBootstrapTest {
    @Test
    void aRejectedReplacementLeavesTheExistingEndpointRoutable() throws Exception {
        try (Fixture fixture = new Fixture();
             ServerSocket current = loopbackListener();
             ServerSocket candidate = loopbackListener()) {
            CompletableFuture<Void> currentDisconnected = acceptedPeer(current, out -> {
                out.writeByte(NodeProtocol.STREAM_END_MARKER);
                out.flush();
            });
            CompletableFuture<Void> rejected = new CompletableFuture<>();
            Thread.startVirtualThread(() -> {
                try (Socket socket = candidate.accept()) {
                    socket.setSoTimeout(3_000);
                    var input = new DataInputStream(socket.getInputStream());
                    readJoin(input);
                    socket.getOutputStream().write(NodeProtocol.RESP_REJECT);
                    assertEquals(-1, input.read(), "failed candidates must release their sockets");
                    rejected.complete(null);
                } catch (Throwable error) {
                    rejected.completeExceptionally(error);
                }
            });
            fixture.heartbeat(current);
            List<Node<String, String>> before = fixture.ring.nodes();
            assertEquals(2, before.size());

            fixture.heartbeat(candidate);
            rejected.get(2, TimeUnit.SECONDS);
            fixture.heartbeat(current);

            assertEquals(before, fixture.ring.nodes());
            assertFalse(currentDisconnected.isDone());
            Object currentMember = ((Map<?, ?>) field(fixture.service, "members").get(fixture.service)).get("remote");
            field(currentMember, "lastSeen").setLong(currentMember, 0L);
            var prune = CoordinationService.class.getDeclaredMethod("pruneDeadMembers");
            prune.setAccessible(true);
            prune.invoke(fixture.service);
            currentDisconnected.get(2, TimeUnit.SECONDS);
            assertEquals(List.of("local"), fixture.ring.nodes().stream().map(Node::id).toList());
        }
    }

    @Test
    void addressChangeRetiresAnActiveBootstrapAndKeepsTheReplacementAlive() throws Exception {
        try (Fixture fixture = new Fixture();
             ServerSocket oldEndpoint = loopbackListener();
             ServerSocket newEndpoint = loopbackListener()) {
            CompletableFuture<Void> oldStreaming = new CompletableFuture<>();
            CompletableFuture<Void> oldDisconnected = acceptedPeer(oldEndpoint, out -> oldStreaming.complete(null));
            CompletableFuture<Void> newDisconnected = acceptedPeer(newEndpoint, out -> {
                writeEntry(out, "current", "replacement");
                out.writeByte(NodeProtocol.STREAM_END_MARKER);
                out.flush();
            });

            CompletableFuture<Void> oldHeartbeat = new CompletableFuture<>();
            Thread.startVirtualThread(() -> {
                try {
                    fixture.heartbeat(oldEndpoint);
                    oldHeartbeat.complete(null);
                } catch (Throwable error) {
                    oldHeartbeat.completeExceptionally(error);
                }
            });
            oldStreaming.get(2, TimeUnit.SECONDS);
            Node<String, String> oldNode = fixture.remote();

            fixture.heartbeat(newEndpoint);
            oldDisconnected.get(2, TimeUnit.SECONDS);
            oldHeartbeat.get(2, TimeUnit.SECONDS);

            assertNotSame(oldNode, fixture.remote());
            assertEquals(2, fixture.ring.nodes().size());
            assertEquals("replacement", fixture.engine.get("current"));
            assertFalse(newDisconnected.isDone());
            fixture.service.close();
            newDisconnected.get(2, TimeUnit.SECONDS);
        }
    }

    @Test
    void heartbeatCarriesClientAndReplicationHostsIndependently() throws Exception {
        try (Fixture fixture = new Fixture()) {
            String[] fields = fixture.service.heartbeatPayload().split("\\|");
            assertEquals("127.0.0.2", fields[2]);
            assertEquals("127.0.0.1", fields[6]);
            assertEquals(FlushState.Snapshot.EMPTY, FlushState.Snapshot.decode(fields[7]));
        }
    }

    @Test
    void strictPlacementIgnoresAnnouncementsFromOtherMembers() throws Exception {
        try (Fixture fixture = new Fixture(true); ServerSocket outsider = loopbackListener()) {
            outsider.setSoTimeout(100);
            var otherFlush = new FlushState().schedule(0);

            fixture.service.processMembershipPacket("outsider", "127.0.0.1", outsider.getLocalPort(),
                    200, otherFlush);

            assertEquals(List.of("local"), fixture.ring.nodes().stream().map(Node::id).toList());
            assertEquals(FlushState.Snapshot.EMPTY, fixture.engine.flushState().snapshot());
            assertThrows(java.net.SocketTimeoutException.class, outsider::accept);
        }
    }

    @Test
    void truncatedSnapshotIsRetriedOnTheNextHeartbeatAndCompletedSnapshotIsNotRepeated() throws Exception {
        verifySnapshotRetry(false);
    }

    @Test
    void oversizedSnapshotFieldIsRejectedBeforeReceivingItsPayloadAndCanBeRetried() throws Exception {
        verifySnapshotRetry(true);
    }

    private void verifySnapshotRetry(boolean oversizedField) throws Exception {
        AtomicInteger streams = new AtomicInteger();
        CompletableFuture<Void> peerFinished = new CompletableFuture<>();
        try (Fixture fixture = new Fixture(); ServerSocket peer = loopbackListener()) {
            CoordinationService service = fixture.service;
            CacheEngine<String, String> engine = fixture.engine;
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
                        output.writeLong(200);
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
                fixture.heartbeat(peer);
                assertEquals("one", engine.get("first"));
                assertNull(engine.get("second"));
                Object member = ((Map<?, ?>) field(service, "members").get(service)).get("remote");
                assertFalse(field(member, "bootstrapped").getBoolean(member));

                fixture.heartbeat(peer);
                peerFinished.get(2, TimeUnit.SECONDS);
                assertEquals("two", engine.get("second"));
                assertTrue(field(member, "bootstrapped").getBoolean(member));

                fixture.heartbeat(peer);
                assertEquals(2, streams.get());
            } finally {
                peer.close();
                peerThread.join(4_000);
            }
        }
    }

    private static ServerSocket loopbackListener() throws Exception {
        ServerSocket socket = new ServerSocket(0, 5, InetAddress.getByName("127.0.0.1"));
        socket.setSoTimeout(3_000);
        return socket;
    }

    private interface SnapshotResponse {
        void write(DataOutputStream output) throws Exception;
    }

    private static CompletableFuture<Void> acceptedPeer(ServerSocket server, SnapshotResponse response) {
        CompletableFuture<Void> closed = new CompletableFuture<>();
        Thread.startVirtualThread(() -> {
            try (Socket socket = server.accept()) {
                socket.setSoTimeout(3_000);
                var input = new DataInputStream(socket.getInputStream());
                var output = new DataOutputStream(socket.getOutputStream());
                readJoin(input);
                byte[] id = "remote".getBytes(StandardCharsets.UTF_8);
                output.writeByte(NodeProtocol.RESP_ACCEPT);
                output.writeInt(id.length);
                output.write(id);
                output.writeLong(200);
                output.flush();
                assertEquals(NodeProtocol.CMD_STREAM, input.readByte());
                response.write(output);
                assertEquals(-1, input.read(), "retiring the member must close its socket");
                closed.complete(null);
            } catch (Throwable error) {
                closed.completeExceptionally(error);
            }
        });
        return closed;
    }

    private static void readJoin(DataInputStream input) throws Exception {
        assertEquals(NodeProtocol.CMD_JOIN, input.readByte());
        input.readNBytes(input.readInt());
        input.readLong();
    }

    private static final class Fixture implements AutoCloseable {
        final Vertx vertx = Vertx.vertx();
        final CacheEngine<String, String> engine = CacheEngine.builder(StringCodec.UTF8, StringCodec.UTF8)
                .segments(1).maxCapacity(16).vertx(vertx).build();
        final ConsistentHashRing<Node<String, String>> ring = new ConsistentHashRing<>(Arrays::hashCode, 16);
        final CoordinationService service;

        Fixture() throws Exception {
            this(false);
        }

        Fixture(boolean strict) throws Exception {
            var builder = new SmallRyeConfigBuilder().withMapping(AppProperties.class)
                    .withConverter(Duration.class, 100, new DurationConverter())
                    .withDefaultValue("app.agent.advertised-host", "127.0.0.1")
                    .withDefaultValue("app.cluster.replication-factor", "2")
                    .withDefaultValue("app.cluster.replication.connect-timeout-millis", "500")
                    .withDefaultValue("app.cluster.replication.advertise-host", "127.0.0.2")
                    .withDefaultValue("app.network.host", "127.0.0.1");
            if (strict) {
                builder.withDefaultValue("app.cluster.read-repair.quorum-policy", "STRICT")
                        .withDefaultValue("app.cluster.strict-members", "local,remote");
            }
            AppProperties properties = builder.build().getConfigMapping(AppProperties.class);
            Node<String, String> local = new Node<>() {
                public String id() { return "local"; }
                public boolean set(String key, String value, Duration ttl) { return engine.set(key, value, ttl); }
                public String get(String key) { return engine.get(key); }
                public boolean delete(String key) { return engine.delete(key); }
                public boolean compareAndSwap(String key, String value, long expectedCas, Duration ttl) { return false; }
                public void clear() { engine.clear(); }
            };
            ring.addNode(local, local.id().getBytes(StandardCharsets.UTF_8));
            service = new CoordinationService(ring, local, new ClusterState(local.id(), null),
                    new HintedHandoffService(null), engine, properties, vertx, null);
            field(service, "running").set(service, true);
        }

        void heartbeat(ServerSocket endpoint) {
            service.processMembershipPacket("remote", "127.0.0.1", endpoint.getLocalPort(), 200, FlushState.Snapshot.EMPTY);
        }

        Node<String, String> remote() {
            return ring.nodes().stream().filter(node -> node.id().equals("remote")).findFirst().orElseThrow();
        }

        @Override
        public void close() throws Exception {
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
