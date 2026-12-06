package com.cancache.agent.cluster.coordination;

import com.cancache.agent.cluster.ClusterState;
import com.cancache.agent.cluster.FlushState;
import com.cancache.agent.cluster.ReplicaRecord;
import com.cancache.agent.config.AppProperties;
import com.cancache.agent.constants.NodeProtocol;
import com.cancache.agent.core.CacheEngine;
import io.quarkus.runtime.Startup;
import io.vertx.core.Vertx;
import io.vertx.core.WorkerExecutor;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.net.NetServer;
import io.vertx.core.net.NetServerOptions;
import io.vertx.core.net.NetSocket;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import org.jboss.logging.Logger;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Diğer düğümlerden gelen replikasyon komutlarını kabul ederek {@link CacheEngine}
 * üzerinde uygulayan Vert.x tabanlı TCP sunucusudur. Komut protokolü, {@link RemoteNode}
 * tarafından kullanılan tek baytlık mesajlardan oluşur ve her bağlantı üzerinde
 * gelen istekler sıralı olarak işlenir. Ağ işlemleri Vert.x event-loop'larında
 * yürütülürken, önbellek operasyonları paylaşılan worker havuzu üzerinden
 * çalıştırılarak bloklama engellenir.
 */
@Singleton
@Startup
public class ReplicationServer implements AutoCloseable
{
    private static final Logger LOG = Logger.getLogger(ReplicationServer.class);

    private final CacheEngine<String, String> engine;
    private final AppProperties.Replication config;
    private final AppProperties.Cancache cancacheConfig;
    private final ClusterState clusterState;
    private final WorkerExecutor workerExecutor;
    private final Vertx vertx;

    private volatile boolean running;
    private NetServer netServer;
    private int maxValueBytes;
    private long streamWriteTimeoutMillis;
    private final Set<ReplicationConnection> connections = ConcurrentHashMap.newKeySet();

    @Inject
    public ReplicationServer(CacheEngine<String, String> engine,
                             ClusterState clusterState,
                             AppProperties properties,
                             WorkerExecutor workerExecutor,
                             Vertx vertx)
    {
        this.engine = engine;
        this.clusterState = clusterState;
        this.config = properties.cluster().replication();
        this.cancacheConfig = properties.cancache();
        this.workerExecutor = workerExecutor;
        this.vertx = vertx;
    }

    @PostConstruct
    void start()
    {
        maxValueBytes = ReplicationLimits.maxValueBytes(cancacheConfig.maxItemSizeBytes());
        // Bound stalled snapshot writes using the replication connection timeout,
        // with the same five-second minimum as the blocking replication client.
        streamWriteTimeoutMillis = Math.max(5_000L, Math.min(60_000L, 2L * config.connectTimeoutMillis()));
        NetServerOptions options = new NetServerOptions()
                .setHost(config.bindHost())
                .setPort(config.port())
                .setTcpNoDelay(true)
                .setReuseAddress(true);

        netServer = vertx.createNetServer(options);
        netServer.connectHandler(this::onClientConnected);
        try {
            netServer.listen().toCompletionStage().toCompletableFuture().join();
        } catch (RuntimeException e) {
            throw new IllegalStateException("Failed to bind replication port", e);
        }

        running = true;
        LOG.infof("Replication server listening on %s:%d (advertised as %s:%d)",
                config.bindHost(), netServer.actualPort(), config.advertiseHost(), config.port());
    }

    private void onClientConnected(NetSocket socket)
    {
        if (!running) {
            socket.close();
            return;
        }

        ReplicationConnection connection = new ReplicationConnection(socket);
        connections.add(connection);
        socket.closeHandler(v -> {
            connection.onClosed();
            connections.remove(connection);
        });
        socket.exceptionHandler(e -> {
            if (LOG.isDebugEnabled()) {
                LOG.debugf(e, "Replication client %s disconnected with error", socket.remoteAddress());
            }
            socket.close();
        });
        socket.handler(connection::handleData);
    }

    public int actualPort()
    {
        return netServer == null ? -1 : netServer.actualPort();
    }

    @PreDestroy
    @Override
    public void close()
    {
        running = false;
        for (ReplicationConnection connection : connections) {
            connection.closeSilently();
        }
        connections.clear();
        if (netServer != null) {
            try {
                netServer.close().toCompletionStage().toCompletableFuture().join();
            } catch (Exception ignored) {
            }
        }
    }

    private final class ReplicationConnection
    {
        private final NetSocket socket;
        private final ByteBufferReader reader = new ByteBufferReader();

        private boolean closed;
        private boolean processing;
        private CommandDecoder decoder;

        private ReplicationConnection(NetSocket socket)
        {
            this.socket = socket;
        }

        private void handleData(Buffer buffer)
        {
            if (closed) {
                return;
            }
            reader.append(buffer);
            processBuffer();
        }

        private void processBuffer()
        {
            while (!closed && !processing)
            {
                if (decoder == null) {
                    if (!reader.has(1)) {
                        return;
                    }
                    byte command = reader.readByte();
                    decoder = decoderFor(command);
                    if (decoder == null) {
                        LOG.warnf("Unknown replication command %d from %s",
                                command & 0xff, socket.remoteAddress());
                        close();
                        return;
                    }
                }

                try {
                    CommandAction action = decoder.tryDecode(reader);
                    if (action == null) {
                        return;
                    }
                    decoder = null;
                    reader.compact();
                    executeCommand(action);
                    return;
                } catch (IOException e) {
                    LOG.debugf(e, "Failed to decode replication command from %s", socket.remoteAddress());
                    close();
                    return;
                }
            }
        }

        private void executeCommand(CommandAction action)
        {
            processing = true;
            socket.pause();
            workerExecutor.executeBlocking(action::execute, false).onComplete(ar -> {
                if (closed) {
                    return;
                }
                if (ar.succeeded()) {
                    Buffer response = ar.result();
                    if (response != null && response.length() > 0) {
                        socket.write(response).onComplete(written -> {
                            if (written.failed()) {
                                close();
                            } else {
                                continueReading();
                            }
                        });
                        return;
                    }
                } else {
                    if (LOG.isDebugEnabled()) {
                        LOG.debugf(ar.cause(), "Replication client %s disconnected with error", socket.remoteAddress());
                    }
                    close();
                    return;
                }
                continueReading();
            });
        }

        private void continueReading()
        {
            processing = false;
            if (closed) {
                return;
            }
            processBuffer();
            if (!closed && !processing) {
                socket.resume();
            }
        }

        private CommandDecoder decoderFor(byte command)
        {
            return switch (command) {
                case NodeProtocol.CMD_SET -> new SetCommandDecoder(false);
                case NodeProtocol.CMD_APPLY -> new SetCommandDecoder(true);
                case NodeProtocol.CMD_COMPARE_VALUE -> new CompareValueCommandDecoder();
                case NodeProtocol.CMD_GET -> new GetCommandDecoder();
                case NodeProtocol.CMD_DELETE -> new DeleteCommandDecoder();
                case NodeProtocol.CMD_CLEAR -> new ClearCommandDecoder();
                case NodeProtocol.CMD_INSTALL_FLUSH -> new InstallFlushCommandDecoder();
                case NodeProtocol.CMD_CAS -> new CasCommandDecoder();
                case NodeProtocol.CMD_JOIN -> new JoinCommandDecoder();
                case NodeProtocol.CMD_STREAM -> new StreamCommandDecoder();
                case NodeProtocol.CMD_DIGEST -> new DigestCommandDecoder();
                default -> null;
            };
        }

        private void close()
        {
            if (closed) {
                return;
            }
            closed = true;
            decoder = null;
            reader.reset();
            socket.close();
        }

        private void closeSilently()
        {
            if (closed) {
                return;
            }
            closed = true;
            decoder = null;
            reader.reset();
            socket.close();
        }

        private void onClosed()
        {
            closed = true;
            decoder = null;
            processing = false;
            reader.reset();
        }

        private abstract static class BaseCommandDecoder implements CommandDecoder
        {
            protected void ensureLength(int length, int maximum) throws IOException
            {
                ReplicationLimits.requireLength(length, maximum);
            }
        }

        private final class SetCommandDecoder extends BaseCommandDecoder
        {
            private enum Stage { HEADER, KEY, VALUE }

            private final boolean versionChecked;
            private Stage stage = Stage.HEADER;
            private int keyLength;
            private int valueLength;
            private long expireAt;
            private byte[] keyBytes;
            private byte[] valueBytes;

            private SetCommandDecoder(boolean versionChecked)
            {
                this.versionChecked = versionChecked;
            }

            @Override
            public CommandAction tryDecode(ByteBufferReader reader) throws IOException
            {
                while (true) {
                    switch (stage) {
                        case HEADER -> {
                            if (!reader.has(4 + 4 + 8)) {
                                return null;
                            }
                            keyLength = reader.readInt();
                            valueLength = reader.readInt();
                            expireAt = reader.readLong();
                            ensureLength(keyLength, ReplicationLimits.MAX_KEY_BYTES);
                            ensureLength(valueLength, maxValueBytes);
                            stage = Stage.KEY;
                        }
                        case KEY -> {
                            if (!reader.has(keyLength)) {
                                return null;
                            }
                            keyBytes = reader.readBytes(keyLength);
                            stage = Stage.VALUE;
                        }
                        case VALUE -> {
                            if (!reader.has(valueLength)) {
                                return null;
                            }
                            valueBytes = reader.readBytes(valueLength);
                            return versionChecked
                                    ? () -> handleConditionalSet(keyBytes, valueBytes, expireAt, null, true)
                                    : () -> handleSet(keyBytes, valueBytes, expireAt);
                        }
                    }
                }
            }
        }

        private final class CompareValueCommandDecoder extends BaseCommandDecoder
        {
            private enum Stage { HEADER, KEY, EXPECTED, VALUE }

            private Stage stage = Stage.HEADER;
            private int keyLength;
            private int valueLength;
            private int expectedLength;
            private long expireAt;
            private byte[] keyBytes;
            private byte[] expectedBytes;

            @Override
            public CommandAction tryDecode(ByteBufferReader reader) throws IOException
            {
                while (true) {
                    switch (stage) {
                        case HEADER -> {
                            if (!reader.has(4 + 4 + 4 + 8)) {
                                return null;
                            }
                            keyLength = reader.readInt();
                            valueLength = reader.readInt();
                            expectedLength = reader.readInt();
                            expireAt = reader.readLong();
                            ensureLength(keyLength, ReplicationLimits.MAX_KEY_BYTES);
                            ensureLength(valueLength, maxValueBytes);
                            if (expectedLength < -1) {
                                throw new IOException("invalid expected value length in replication command");
                            }
                            if (expectedLength >= 0) {
                                ensureLength(expectedLength, maxValueBytes);
                            }
                            stage = Stage.KEY;
                        }
                        case KEY -> {
                            if (!reader.has(keyLength)) {
                                return null;
                            }
                            keyBytes = reader.readBytes(keyLength);
                            stage = Stage.EXPECTED;
                        }
                        case EXPECTED -> {
                            if (expectedLength >= 0) {
                                if (!reader.has(expectedLength)) {
                                    return null;
                                }
                                expectedBytes = reader.readBytes(expectedLength);
                            }
                            stage = Stage.VALUE;
                        }
                        case VALUE -> {
                            if (!reader.has(valueLength)) {
                                return null;
                            }
                            byte[] valueBytes = reader.readBytes(valueLength);
                            return () -> handleConditionalSet(keyBytes, valueBytes, expireAt, expectedBytes, false);
                        }
                    }
                }
            }
        }

        private final class GetCommandDecoder extends BaseCommandDecoder
        {
            private enum Stage { LENGTH, KEY }

            private Stage stage = Stage.LENGTH;
            private int keyLength;
            private byte[] keyBytes;

            @Override
            public CommandAction tryDecode(ByteBufferReader reader) throws IOException
            {
                while (true) {
                    switch (stage) {
                        case LENGTH -> {
                            if (!reader.has(4)) {
                                return null;
                            }
                            keyLength = reader.readInt();
                            ensureLength(keyLength, ReplicationLimits.MAX_KEY_BYTES);
                            stage = Stage.KEY;
                        }
                        case KEY -> {
                            if (!reader.has(keyLength)) {
                                return null;
                            }
                            keyBytes = reader.readBytes(keyLength);
                            return () -> handleGet(keyBytes);
                        }
                    }
                }
            }
        }

        private final class DeleteCommandDecoder extends BaseCommandDecoder
        {
            private enum Stage { LENGTH, KEY }

            private Stage stage = Stage.LENGTH;
            private int keyLength;
            private byte[] keyBytes;

            @Override
            public CommandAction tryDecode(ByteBufferReader reader) throws IOException
            {
                while (true) {
                    switch (stage) {
                        case LENGTH -> {
                            if (!reader.has(4)) {
                                return null;
                            }
                            keyLength = reader.readInt();
                            ensureLength(keyLength, ReplicationLimits.MAX_KEY_BYTES);
                            stage = Stage.KEY;
                        }
                        case KEY -> {
                            if (!reader.has(keyLength)) {
                                return null;
                            }
                            keyBytes = reader.readBytes(keyLength);
                            return () -> handleDelete(keyBytes);
                        }
                    }
                }
            }
        }

        private final class ClearCommandDecoder implements CommandDecoder
        {
            @Override
            public CommandAction tryDecode(ByteBufferReader reader)
            {
                return ReplicationConnection.this::handleClear;
            }
        }

        private final class InstallFlushCommandDecoder implements CommandDecoder
        {
            @Override
            public CommandAction tryDecode(ByteBufferReader reader)
            {
                if (!reader.has(FlushState.WIRE_BYTES)) return null;
                var snapshot = FlushState.Snapshot.fromBytes(reader.readBytes(FlushState.WIRE_BYTES));
                return () -> {
                    engine.flushState().merge(snapshot);
                    return Buffer.buffer(1).appendByte(NodeProtocol.RESP_OK);
                };
            }
        }

        private final class CasCommandDecoder extends BaseCommandDecoder
        {
            private enum Stage { HEADER, KEY, VALUE }

            private Stage stage = Stage.HEADER;
            private int keyLength;
            private int valueLength;
            private long expireAt;
            private long expectedCas;
            private byte[] keyBytes;
            private byte[] valueBytes;

            @Override
            public CommandAction tryDecode(ByteBufferReader reader) throws IOException
            {
                while (true) {
                    switch (stage) {
                        case HEADER -> {
                            if (!reader.has(4 + 4 + 8 + 8)) {
                                return null;
                            }
                            keyLength = reader.readInt();
                            valueLength = reader.readInt();
                            expireAt = reader.readLong();
                            expectedCas = reader.readLong();
                            ensureLength(keyLength, ReplicationLimits.MAX_KEY_BYTES);
                            ensureLength(valueLength, maxValueBytes);
                            stage = Stage.KEY;
                        }
                        case KEY -> {
                            if (!reader.has(keyLength)) {
                                return null;
                            }
                            keyBytes = reader.readBytes(keyLength);
                            stage = Stage.VALUE;
                        }
                        case VALUE -> {
                            if (!reader.has(valueLength)) {
                                return null;
                            }
                            valueBytes = reader.readBytes(valueLength);
                            return () -> handleCas(keyBytes, valueBytes, expireAt, expectedCas);
                        }
                    }
                }
            }
        }

        private final class JoinCommandDecoder extends BaseCommandDecoder
        {
            private enum Stage { LENGTH, ID, EPOCH }

            private Stage stage = Stage.LENGTH;
            private int idLength;
            private byte[] idBytes;
            private long epoch;

            @Override
            public CommandAction tryDecode(ByteBufferReader reader) throws IOException
            {
                while (true) {
                    switch (stage) {
                        case LENGTH -> {
                            if (!reader.has(4)) {
                                return null;
                            }
                            idLength = reader.readInt();
                            ensureLength(idLength, ReplicationLimits.MAX_KEY_BYTES);
                            stage = Stage.ID;
                        }
                        case ID -> {
                            if (!reader.has(idLength)) {
                                return null;
                            }
                            idBytes = reader.readBytes(idLength);
                            stage = Stage.EPOCH;
                        }
                        case EPOCH -> {
                            if (!reader.has(8)) {
                                return null;
                            }
                            epoch = reader.readLong();
                            return () -> handleJoin(idBytes, epoch);
                        }
                    }
                }
            }
        }

        private final class StreamCommandDecoder implements CommandDecoder
        {
            @Override
            public CommandAction tryDecode(ByteBufferReader reader)
            {
                return ReplicationConnection.this::handleStream;
            }
        }

        private final class DigestCommandDecoder implements CommandDecoder
        {
            @Override
            public CommandAction tryDecode(ByteBufferReader reader)
            {
                return ReplicationConnection.this::handleDigest;
            }
        }

        private Buffer handleSet(byte[] keyBytes, byte[] valueBytes, long expireAt)
        {
            String key = new String(keyBytes, StandardCharsets.UTF_8);
            String value = new String(valueBytes, StandardCharsets.UTF_8);
            long now = System.currentTimeMillis();

            boolean stored;
            if (expireAt <= 0L) {
                stored = engine.set(key, value);
            } else if (expireAt <= now) {
                stored = false;
            } else {
                long ttlMillis = expireAt - now;
                stored = engine.set(key, value, Duration.ofMillis(ttlMillis));
            }

            return Buffer.buffer(1).appendByte(stored ? NodeProtocol.RESP_TRUE : NodeProtocol.RESP_FALSE);
        }

        private Buffer handleConditionalSet(byte[] keyBytes, byte[] valueBytes, long expireAt,
                                            byte[] expectedBytes, boolean versionChecked)
        {
            String key = new String(keyBytes, StandardCharsets.UTF_8);
            String value = new String(valueBytes, StandardCharsets.UTF_8);
            String expected = expectedBytes == null ? null : new String(expectedBytes, StandardCharsets.UTF_8);
            long now = System.currentTimeMillis();
            // An expired request must not delete a newer value or bypass its predicate.
            if (expireAt > 0L && expireAt <= now) {
                return Buffer.buffer(1).appendByte(NodeProtocol.RESP_FALSE);
            }
            Duration ttl = expireAt <= 0L ? null : Duration.ofMillis(expireAt - now);
            boolean stored = engine.setIf(key, value, ttl, current -> versionChecked
                    ? ReplicaRecord.mayApply(current, value)
                    : Objects.equals(current, expected));
            return Buffer.buffer(1).appendByte(stored ? NodeProtocol.RESP_TRUE : NodeProtocol.RESP_FALSE);
        }

        private Buffer handleGet(byte[] keyBytes)
        {
            String key = new String(keyBytes, StandardCharsets.UTF_8);
            String value = engine.get(key);
            if (value == null) {
                return Buffer.buffer(1).appendByte(NodeProtocol.RESP_MISS);
            }
            byte[] valueBytes = value.getBytes(StandardCharsets.UTF_8);
            return Buffer.buffer(1 + 4 + valueBytes.length)
                    .appendByte(NodeProtocol.RESP_HIT)
                    .appendInt(valueBytes.length)
                    .appendBytes(valueBytes);
        }

        private Buffer handleDelete(byte[] keyBytes)
        {
            String key = new String(keyBytes, StandardCharsets.UTF_8);
            boolean removed = engine.delete(key);
            return Buffer.buffer(1).appendByte(removed ? NodeProtocol.RESP_TRUE : NodeProtocol.RESP_FALSE);
        }

        private Buffer handleClear()
        {
            engine.clear();
            return Buffer.buffer(1).appendByte(NodeProtocol.RESP_OK);
        }

        private Buffer handleCas(byte[] keyBytes, byte[] valueBytes, long expireAt, long expectedCas)
        {
            String key = new String(keyBytes, StandardCharsets.UTF_8);
            String value = new String(valueBytes, StandardCharsets.UTF_8);
            long now = System.currentTimeMillis();

            boolean stored;
            if (expireAt <= 0L) {
                stored = engine.compareAndSwap(key, value, expectedCas, null);
            } else if (expireAt <= now) {
                stored = false;
            } else {
                long ttlMillis = expireAt - now;
                stored = engine.compareAndSwap(key, value, expectedCas, Duration.ofMillis(ttlMillis));
            }

            return Buffer.buffer(1).appendByte(stored ? NodeProtocol.RESP_TRUE : NodeProtocol.RESP_FALSE);
        }

        private Buffer handleJoin(byte[] joinerIdBytes, long joinerEpoch)
        {
            clusterState.observeEpoch(joinerEpoch);
            String joinerId = new String(joinerIdBytes, StandardCharsets.UTF_8);
            if (Objects.equals(joinerId, clusterState.localNodeId())) {
                return Buffer.buffer(1).appendByte(NodeProtocol.RESP_REJECT);
            }

            byte[] idBytes = clusterState.localNodeIdBytes();
            return Buffer.buffer(1 + 4 + idBytes.length + 8)
                    .appendByte(NodeProtocol.RESP_ACCEPT)
                    .appendInt(idBytes.length)
                    .appendBytes(idBytes)
                    .appendLong(clusterState.currentEpoch());
        }

        private Buffer handleStream() throws IOException
        {
            try {
                engine.forEachEntry((key, value, expireAt) -> {
                    try {
                        byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
                        Buffer chunk = Buffer.buffer(1 + 4 + 4 + 8 + keyBytes.length + value.length);
                        chunk.appendByte(NodeProtocol.STREAM_CHUNK_MARKER);
                        chunk.appendInt(keyBytes.length);
                        chunk.appendInt(value.length);
                        chunk.appendLong(expireAt);
                        chunk.appendBytes(keyBytes);
                        chunk.appendBytes(value);
                        // This callback runs on a worker after the segment lock
                        // has been released. Flush one frame before producing
                        // another so a slow peer cannot queue the whole cache.
                        socket.write(chunk).toCompletionStage().toCompletableFuture()
                                .get(streamWriteTimeoutMillis, TimeUnit.MILLISECONDS);
                    }
                    catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new StreamWriteException(new IOException("Replication stream interrupted", e));
                    }
                    catch (ExecutionException | TimeoutException e) {
                        throw new StreamWriteException(new IOException("Replication stream write failed", e));
                    }
                });
            } catch (StreamWriteException e) {
                throw e.unwrap();
            }
            return Buffer.buffer(1).appendByte(NodeProtocol.STREAM_END_MARKER);
        }

        private Buffer handleDigest()
        {
            return Buffer.buffer(8).appendLong(engine.fingerprint());
        }
    }

    private interface CommandDecoder
    {
        CommandAction tryDecode(ByteBufferReader reader) throws IOException;
    }

    @FunctionalInterface
    private interface CommandAction
    {
        Buffer execute() throws Exception;
    }

    private static final class ByteBufferReader
    {
        private Buffer buffer = Buffer.buffer();
        private int readIndex;

        void append(Buffer chunk)
        {
            buffer.appendBuffer(chunk);
        }

        boolean has(int bytes)
        {
            return buffer.length() - readIndex >= bytes;
        }

        byte readByte()
        {
            byte value = buffer.getByte(readIndex);
            readIndex += 1;
            return value;
        }

        int readInt()
        {
            int value = buffer.getInt(readIndex);
            readIndex += 4;
            return value;
        }

        long readLong()
        {
            long value = buffer.getLong(readIndex);
            readIndex += 8;
            return value;
        }

        byte[] readBytes(int length)
        {
            byte[] data = buffer.getBytes(readIndex, readIndex + length);
            readIndex += length;
            return data;
        }

        void compact()
        {
            if (readIndex == 0) {
                return;
            }
            if (readIndex >= buffer.length()) {
                buffer = Buffer.buffer();
                readIndex = 0;
            } else {
                buffer = buffer.getBuffer(readIndex, buffer.length());
                readIndex = 0;
            }
        }

        void reset()
        {
            buffer = Buffer.buffer();
            readIndex = 0;
        }
    }

    private static final class StreamWriteException extends RuntimeException
    {
        private final IOException cause;

        private StreamWriteException(IOException cause)
        {
            super(cause);
            this.cause = cause;
        }

        private IOException unwrap()
        {
            return cause;
        }
    }
}
