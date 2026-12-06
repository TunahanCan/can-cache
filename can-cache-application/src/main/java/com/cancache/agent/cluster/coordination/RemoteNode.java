package com.cancache.agent.cluster.coordination;

import com.cancache.agent.cluster.FlushState;
import com.cancache.agent.cluster.Node;
import com.cancache.agent.cluster.ReplicaRecord;
import com.cancache.agent.constants.NodeProtocol;
import io.vertx.core.Context;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.net.NetClient;
import io.vertx.core.net.NetClientOptions;
import io.vertx.core.net.NetSocket;
import org.jboss.logging.Logger;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

/**
 * Bir başka can-cache örneğinin replikasyon sunucusuna TCP üzerinden bağlanarak
 * {@link Node} sözleşmesini uygulayan hafif bir vekil düğümdür. Yazma işlemleri
 * hedef düğümün bellek motoruna doğrudan iletilir, okuma ve silme çağrıları ise
 * aynı protokol üzerinden yanıtlanır. Vert.x {@link NetClient} altyapısı
 * sayesinde bağlantılar havuzlanarak yeniden kullanılır ve tüm ağ işlemleri
 * asenkron şekilde yürütülür.
 */
public final class RemoteNode implements Node<String, String>, AutoCloseable
{
    private static final Logger LOG = Logger.getLogger(RemoteNode.class);

    private final String id;
    private final String host;
    private final int port;
    private final long connectTimeoutMillis;
    private final long requestTimeoutMillis;
    private final long requestTimeoutNanos;
    private final NetClient netClient;
    private final int maxPoolSize;
    private final int maxResponseBytes;
    private final BlockingQueue<PooledConnection> pool;
    private final Set<PooledConnection> allConnections = ConcurrentHashMap.newKeySet();
    private final AtomicInteger openConnections = new AtomicInteger();
    private final Object poolMonitor = new Object();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final ExecutorService requestExecutor;

    // Metrics
    private final AtomicLong totalRequests = new AtomicLong();
    private final AtomicLong failedRequests = new AtomicLong();
    private final AtomicLong totalLatencyNanos = new AtomicLong();
    private final AtomicInteger activeRequests = new AtomicInteger();

    public RemoteNode(String id, String host, int port, int connectTimeoutMillis, Vertx vertx)
    {
        this(id, host, port, connectTimeoutMillis, vertx, 0, 0);
    }

    public RemoteNode(String id, String host, int port, int connectTimeoutMillis, Vertx vertx,
                      int maxPoolSize, int requestQueueCapacity)
    {
        this(id, host, port, connectTimeoutMillis, vertx, maxPoolSize, requestQueueCapacity,
                ReplicationLimits.maxValueBytes(1_048_576));
    }

    RemoteNode(String id, String host, int port, int connectTimeoutMillis, Vertx vertx,
               int maxPoolSize, int requestQueueCapacity, int maxResponseBytes)
    {
        this.id = Objects.requireNonNull(id, "id");
        this.host = Objects.requireNonNull(host, "host");
        this.port = port;
        this.connectTimeoutMillis = Math.max(100, connectTimeoutMillis);
        this.requestTimeoutMillis = Math.max(5_000L, this.connectTimeoutMillis * 2L);
        this.requestTimeoutNanos = TimeUnit.MILLISECONDS.toNanos(this.requestTimeoutMillis);
        this.maxPoolSize = maxPoolSize > 0 ? Math.max(1, maxPoolSize) : Math.max(2, Runtime.getRuntime().availableProcessors());
        this.maxResponseBytes = Math.max(1, maxResponseBytes);
        this.pool = new LinkedBlockingQueue<>(this.maxPoolSize);

        int connectTimeoutMillisValue = (int) this.connectTimeoutMillis;
        NetClientOptions options = new NetClientOptions()
                .setConnectTimeout(connectTimeoutMillisValue)
                .setTcpNoDelay(true)
                .setReuseAddress(true);
        this.netClient = vertx.createNetClient(options);
        int maxRequestThreads = Math.max(2, this.maxPoolSize);
        int boundedQueueCapacity = requestQueueCapacity > 0 ? requestQueueCapacity : this.maxPoolSize * 8;
        this.requestExecutor = new ThreadPoolExecutor(
                maxRequestThreads,
                maxRequestThreads,
                0L,
                TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(Math.max(1, boundedQueueCapacity)),
                Thread.ofVirtual().name("remote-node-" + id + "-", 0).factory(),
                new ThreadPoolExecutor.AbortPolicy());
    }

    @Override
    public boolean set(String key, String value, Duration ttl)
    {
        return store(NodeProtocol.CMD_SET, key, value, ttl);
    }

    @Override
    public boolean apply(String key, String value, Duration ttl)
    {
        return store(NodeProtocol.CMD_APPLY, key, value, ttl);
    }

    private boolean store(byte command, String key, String value, Duration ttl)
    {
        byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
        byte[] valueBytes = value.getBytes(StandardCharsets.UTF_8);
        long expireAt = expiryMillis(ttl);
        Buffer request = Buffer.buffer(1 + 4 + 4 + 8 + keyBytes.length + valueBytes.length)
                .appendByte(command)
                .appendInt(keyBytes.length)
                .appendInt(valueBytes.length)
                .appendLong(expireAt)
                .appendBytes(keyBytes)
                .appendBytes(valueBytes);
        return execute(connection -> send(connection, request,
                new BooleanResponseParser(NodeProtocol.RESP_TRUE,
                NodeProtocol.RESP_FALSE)));
    }

    @Override
    public boolean compareAndSet(String key, String expected, String value, Duration ttl)
    {
        byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
        byte[] valueBytes = value.getBytes(StandardCharsets.UTF_8);
        byte[] expectedBytes = expected == null ? new byte[0] : expected.getBytes(StandardCharsets.UTF_8);
        Buffer request = Buffer.buffer(1 + 4 + 4 + 4 + 8
                + keyBytes.length + expectedBytes.length + valueBytes.length)
                .appendByte(NodeProtocol.CMD_COMPARE_VALUE)
                .appendInt(keyBytes.length)
                .appendInt(valueBytes.length)
                .appendInt(expected == null ? -1 : expectedBytes.length)
                .appendLong(expiryMillis(ttl))
                .appendBytes(keyBytes)
                .appendBytes(expectedBytes)
                .appendBytes(valueBytes);
        return execute(connection -> send(connection, request,
                new BooleanResponseParser(NodeProtocol.RESP_TRUE, NodeProtocol.RESP_FALSE)));
    }

    @Override
    public String get(String key)
    {
        byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
        Buffer request = Buffer.buffer(1 + 4 + keyBytes.length)
                .appendByte(NodeProtocol.CMD_GET)
                .appendInt(keyBytes.length)
                .appendBytes(keyBytes);
        return execute(connection ->
                send(connection, request, new GetResponseParser(maxResponseBytes)));
    }

    @Override
    public boolean delete(String key)
    {
        byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
        Buffer request = Buffer.buffer(1 + 4 + keyBytes.length)
                .appendByte(NodeProtocol.CMD_DELETE)
                .appendInt(keyBytes.length)
                .appendBytes(keyBytes);
        return execute(connection -> send(connection, request,
                new BooleanResponseParser(NodeProtocol.RESP_TRUE, NodeProtocol.RESP_FALSE)));
    }

    @Override
    public boolean replayLegacyDelete(String key)
    {
        String current = get(key);
        if (current == null) return false;
        ReplicaRecord previous = ReplicaRecord.decode(current);
        if (previous != null && !previous.generation().equals(FlushState.Generation.INITIAL)) return false;
        String tombstone = ReplicaRecord.create(null, null, previous == null ? 0 : previous.revision()).encode();
        return compareAndSet(key, current, tombstone, null);
    }

    @Override
    public boolean compareAndSwap(String key, String value, long expectedCas, Duration ttl)
    {
        byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
        byte[] valueBytes = value.getBytes(StandardCharsets.UTF_8);
        long expireAt = expiryMillis(ttl);
        Buffer request = Buffer.buffer(1 + 4 + 4 + 8 + 8 + keyBytes.length + valueBytes.length)
                .appendByte(NodeProtocol.CMD_CAS)
                .appendInt(keyBytes.length)
                .appendInt(valueBytes.length)
                .appendLong(expireAt)
                .appendLong(expectedCas)
                .appendBytes(keyBytes)
                .appendBytes(valueBytes);
        return execute(connection -> send(connection, request,
                new BooleanResponseParser(NodeProtocol.RESP_TRUE, NodeProtocol.RESP_FALSE)));
    }

    @Override
    public void clear()
    {
        Buffer request = Buffer.buffer(1)
                .appendByte(NodeProtocol.CMD_CLEAR);
        execute(connection -> send(connection, request, new ClearResponseParser()));
    }

    @Override
    public void installFlush(FlushState.Snapshot snapshot)
    {
        Buffer request = Buffer.buffer(1 + FlushState.WIRE_BYTES)
                .appendByte(NodeProtocol.CMD_INSTALL_FLUSH).appendBytes(snapshot.bytes());
        execute(connection -> send(connection, request, new ClearResponseParser()));
    }

    @Override
    public String id()
    {
        return id;
    }

    private <T> T execute(Function<PooledConnection, CompletableFuture<T>> action)
    {
        if (Context.isOnEventLoopThread()) {
            throw new IllegalStateException("Remote node commands must run on a worker or virtual thread");
        }
        if (Thread.currentThread().isVirtual())
        {
            return executeInternal(action);
        }

        CompletableFuture<T> result = new CompletableFuture<>();
        try {
            requestExecutor.execute(() -> {
                try {
                    result.complete(executeInternal(action));
                } catch (Throwable t) {
                    result.completeExceptionally(t);
                }
            });
        } catch (RejectedExecutionException e) {
            throw communicationError("Remote node executor rejected task", e);
        }

        try {
            return result.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw communicationError("Interrupted while waiting for remote response", e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause() != null ? e.getCause() : e;
            if (cause instanceof RuntimeException runtime) {
                throw runtime;
            }
            if (cause instanceof Error error) {
                throw error;
            }
            throw communicationError("Remote command failed", cause);
        }
    }

    private <T> T executeInternal(Function<PooledConnection, CompletableFuture<T>> action)
    {
        if (closed.get()) {
            throw new IllegalStateException("Remote node " + id + " is closed");
        }

        long startNanos = System.nanoTime();
        totalRequests.incrementAndGet();
        activeRequests.incrementAndGet();

        try (ConnectionLease lease = new ConnectionLease(acquireConnection())) {
            CompletableFuture<T> future;
            try {
                future = Objects.requireNonNull(action.apply(lease.connection()),
                        "action returned null future");
            } catch (RuntimeException | Error e) {
                lease.discard(e);
                failedRequests.incrementAndGet();
                throw communicationError("Remote command dispatch failed", e);
            }
            return awaitResult(future, lease);
        } catch (IOException e) {
            failedRequests.incrementAndGet();
            throw communicationError("Failed to acquire connection", e);
        } finally {
            activeRequests.decrementAndGet();
            totalLatencyNanos.addAndGet(System.nanoTime() - startNanos);
        }
    }

    private <T> T awaitResult(CompletableFuture<T> future, ConnectionLease lease)
    {
        boolean succeeded = false;
        try {
            T result = future.get(requestTimeoutMillis, TimeUnit.MILLISECONDS);
            succeeded = true;
            return result;
        } catch (TimeoutException e) {
            lease.discard(e);
            throw communicationError("Request to node timed out", e);
        } catch (CancellationException e) {
            lease.discard(e);
            throw communicationError("Request to node was cancelled", e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause() != null ? e.getCause() : e;
            lease.discard(cause);
            if (cause instanceof RuntimeException runtime) {
                throw communicationError("Remote command failed", runtime);
            }
            if (cause instanceof Exception exception) {
                throw communicationError("Remote command failed", exception);
            }
            throw communicationError("Remote command failed", cause);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            lease.discard(e);
            throw communicationError("Interrupted while waiting for remote response", e);
        } finally {
            if (!succeeded) failedRequests.incrementAndGet();
        }
    }

    private IllegalStateException communicationError(String message, Throwable cause)
    {
        return new IllegalStateException(message + " from node " + id + " at " + host + ':' + port, cause);
    }

    private PooledConnection acquireConnection() throws IOException
    {
        long deadline = System.nanoTime() + requestTimeoutNanos;
        PooledConnection pooled;
        synchronized (poolMonitor) {
            while (true) {
                if (closed.get()) {
                    throw new IOException("Remote node is closed");
                }
                pooled = pool.poll();
                if (pooled != null) break;
                if (openConnections.get() < maxPoolSize) {
                    openConnections.incrementAndGet();
                    break;
                }
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0L) {
                    throw new IOException("Timeout acquiring pooled connection");
                }
                try {
                    TimeUnit.NANOSECONDS.timedWait(poolMonitor, remaining);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Interrupted while waiting for pooled connection", e);
                }
            }
        }
        if (pooled != null) {
            pooled.socket.resume();
            return pooled;
        }
        try {
            pooled = createConnection();
        } catch (IOException | RuntimeException | Error e) {
            connectionSlotReleased();
            throw e;
        }
        if (closed.get()) {
            discard(pooled);
            throw new IOException("Remote node is closed");
        }
        return pooled;
    }

    private PooledConnection createConnection() throws IOException
    {
        CompletableFuture<NetSocket> future = new CompletableFuture<>();
        netClient.connect(port, host).onComplete(ar -> {
            if (ar.succeeded()) {
                if (!future.complete(ar.result())) {
                    ar.result().close();
                }
            } else {
                future.completeExceptionally(ar.cause());
            }
        });

        NetSocket socket;
        try {
            socket = future.get(connectTimeoutMillis, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            cancelConnection(future);
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while connecting", e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause() != null ? e.getCause() : e;
            if (cause instanceof IOException io) {
                throw io;
            }
            throw new IOException("Failed to open connection", cause);
        } catch (TimeoutException e) {
            cancelConnection(future);
            throw new IOException("Connection timed out", e);
        }

        PooledConnection connection = new PooledConnection(socket);
        allConnections.add(connection);
        socket.pause();
        socket.handler(null);
        socket.exceptionHandler(null);
        socket.closeHandler(v -> {
            synchronized (poolMonitor) {
                connection.closed = true;
                pool.remove(connection);
                allConnections.remove(connection);
                connectionSlotReleased();
            }
            Promise<?> pending = connection.clearInFlight();
            if (pending != null) {
                pending.tryFail(new IOException("Connection closed"));
            }
        });
        return connection;
    }

    private void connectionSlotReleased()
    {
        synchronized (poolMonitor) {
            openConnections.decrementAndGet();
            poolMonitor.notifyAll();
        }
    }

    private static void cancelConnection(CompletableFuture<NetSocket> future)
    {
        // A connection may win the race with get() timing out or being interrupted.
        // Close that socket too, instead of leaving it outside the pool.
        if (!future.cancel(false)) {
            future.thenAccept(NetSocket::close);
        }
    }

    private void release(PooledConnection connection)
    {
        if (connection == null) {
            return;
        }
        connection.clearInFlight();
        connection.socket.pause();
        synchronized (poolMonitor) {
            if (!closed.get() && !connection.closed && pool.offer(connection)) {
                poolMonitor.notifyAll();
                return;
            }
        }
        discard(connection);
    }

    private void discard(PooledConnection connection)
    {
        if (connection == null) {
            return;
        }
        Promise<?> pending = connection.clearInFlight();
        if (pending != null) {
            pending.tryFail(new IOException("Connection discarded"));
        }
        synchronized (poolMonitor) {
            pool.remove(connection);
            allConnections.remove(connection);
            if (connection.closed) return;
            connection.closed = true;
        }
        try {
            connection.socket.close();
        } catch (Exception e) {
            if (LOG.isDebugEnabled()) {
                LOG.debugf(e, "Failed to close socket for remote node %s at %s:%d", id, host, port);
            }
        }
    }

    private <T> CompletableFuture<T> send(PooledConnection connection, Buffer request, ResponseParser<T> parser)
    {
        Promise<T> promise = Promise.promise();
        if (!connection.register(promise)) {
            promise.fail(new IllegalStateException("Connection already in use"));
            return promise.future().toCompletionStage().toCompletableFuture();
        }

        NetSocket socket = connection.socket;
        socket.handler(buffer -> {
            try {
                parser.handle(buffer);
                if (parser.completed()) {
                    promise.tryComplete(parser.result());
                }
            } catch (Exception e) {
                promise.tryFail(e);
            }
        });
        socket.exceptionHandler(promise::tryFail);
        socket.resume();
        socket.write(request).onComplete(ar -> {
            if (ar.failed()) {
                promise.tryFail(ar.cause());
            }
        });
        return promise.future().andThen(ar -> {
            connection.clear(promise);
            socket.handler(null);
            socket.exceptionHandler(null);
            parser.reset();
        }).toCompletionStage().toCompletableFuture();
    }

    private long expiryMillis(Duration ttl)
    {
        if (ttl == null || ttl.isZero() || ttl.isNegative()) {
            return 0L;
        }
        try {
            return Math.addExact(System.currentTimeMillis(), ttl.toMillis());
        } catch (ArithmeticException overflow) {
            return Long.MAX_VALUE;
        }
    }

    // ==================== Metrics API ====================

    /**
     * Toplam istek sayısını döndürür.
     */
    public long getTotalRequests()
    {
        return totalRequests.get();
    }

    /**
     * Başarısız istek sayısını döndürür.
     */
    public long getFailedRequests()
    {
        return failedRequests.get();
    }

    /**
     * Aktif istek sayısını döndürür.
     */
    public int getActiveRequests()
    {
        return activeRequests.get();
    }

    /**
     * Ortalama gecikmeyi milisaniye cinsinden döndürür.
     */
    public double getAverageLatencyMillis()
    {
        long total = totalRequests.get();
        if (total == 0) {
            return 0.0;
        }
        return TimeUnit.NANOSECONDS.toMillis(totalLatencyNanos.get()) / (double) total;
    }

    /**
     * Açık bağlantı sayısını döndürür.
     */
    public int getOpenConnections()
    {
        return openConnections.get();
    }

    /**
     * Havuzdaki boşta bekleyen bağlantı sayısını döndürür.
     */
    public int getIdleConnections()
    {
        return pool.size();
    }

    @Override
    public void close()
    {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        synchronized (poolMonitor) {
            poolMonitor.notifyAll();
        }
        PooledConnection pooled;
        while ((pooled = pool.poll()) != null) {
            discard(pooled);
        }
        for (PooledConnection connection : allConnections.toArray(new PooledConnection[0])) {
            discard(connection);
        }
        requestExecutor.shutdown();
        try {
            var closing = netClient.close();
            if (Context.isOnEventLoopThread()) {
                closing.onFailure(error -> LOG.debugf(error,
                        "Failed to close net client for remote node %s at %s:%d", id, host, port));
            } else {
                closing.toCompletionStage().toCompletableFuture().join();
            }
        } catch (Exception e) {
            if (LOG.isDebugEnabled()) {
                LOG.debugf(e, "Failed to close net client for remote node %s at %s:%d", id, host, port);
            }
        }
    }

    private final class ConnectionLease implements AutoCloseable
    {
        private PooledConnection connection;
        private boolean discard;

        private ConnectionLease(PooledConnection connection)
        {
            this.connection = Objects.requireNonNull(connection, "connection");
        }

        private PooledConnection connection()
        {
            if (connection == null) {
                throw new IllegalStateException("Connection lease is closed");
            }
            return connection;
        }

        private void discard(Throwable cause)
        {
            discard = true;
            if (cause != null && LOG.isDebugEnabled()) {
                LOG.debugf(cause, "Discarding connection to node %s at %s:%d", id, host, port);
            }
        }

        @Override
        public void close()
        {
            if (connection == null) {
                return;
            }
            PooledConnection pooled = connection;
            connection = null;
            if (discard) {
                RemoteNode.this.discard(pooled);
            } else {
                RemoteNode.this.release(pooled);
            }
        }
    }

    private sealed interface ResponseParser<T> permits AbstractResponseParser
    {
        void handle(Buffer buffer) throws IOException;

        boolean completed();

        T result();

        void reset();
    }

    private abstract static sealed class AbstractResponseParser<T> implements ResponseParser<T>
            permits BooleanResponseParser, ClearResponseParser, GetResponseParser
    {
        protected final ByteBufferReader reader = new ByteBufferReader();
        protected boolean complete;
        protected T result;

        @Override
        public void handle(Buffer buffer) throws IOException
        {
            reader.append(buffer);
            parse();
        }

        protected abstract void parse() throws IOException;

        @Override
        public boolean completed()
        {
            return complete;
        }

        @Override
        public T result()
        {
            return result;
        }

        @Override
        public void reset()
        {
            reader.reset();
            complete = false;
            result = null;
        }
    }

    private static final class BooleanResponseParser extends AbstractResponseParser<Boolean>
    {
        private final byte trueByte;
        private final byte falseByte;

        private BooleanResponseParser(byte trueByte, byte falseByte)
        {
            this.trueByte = trueByte;
            this.falseByte = falseByte;
        }

        @Override
        protected void parse() throws IOException
        {
            if (reader.has(1)) {
                return;
            }
            byte response = reader.readByte();
            if (response == trueByte) {
                result = Boolean.TRUE;
                complete = true;
            } else if (response == falseByte) {
                result = Boolean.FALSE;
                complete = true;
            } else {
                throw new IOException("unexpected boolean response: " + (char) response);
            }
        }
    }

    private static final class ClearResponseParser extends AbstractResponseParser<Void>
    {
        @Override
        protected void parse() throws IOException
        {
            if (reader.has(1)) {
                return;
            }
            byte response = reader.readByte();
            if (response != NodeProtocol.RESP_OK) {
                throw new IOException("unexpected response to clear: " + (char) response);
            }
            complete = true;
        }
    }

    private static final class GetResponseParser extends AbstractResponseParser<String>
    {
        private enum State { STATUS, LENGTH, VALUE }

        private State state = State.STATUS;
        private int valueLength;
        private final int maxValueLength;

        private GetResponseParser(int maxValueLength)
        {
            this.maxValueLength = maxValueLength;
        }

        @Override
        protected void parse() throws IOException
        {
            while (!complete) {
                switch (state) {
                    case STATUS -> {
                        if (reader.has(1)) {
                            return;
                        }
                        byte response = reader.readByte();
                        if (response == NodeProtocol.RESP_MISS) {
                            result = null;
                            complete = true;
                            return;
                        }
                        if (response != NodeProtocol.RESP_HIT) {
                            throw new IOException("unexpected response to get: " + (char) response);
                        }
                        state = State.LENGTH;
                    }
                    case LENGTH -> {
                        if (reader.has(4)) {
                            return;
                        }
                        valueLength = reader.readInt();
                        ReplicationLimits.requireLength(valueLength, maxValueLength);
                        state = State.VALUE;
                    }
                    case VALUE -> {
                        if (reader.has(valueLength)) {
                            return;
                        }
                        byte[] valueBytes = reader.readBytes(valueLength);
                        result = new String(valueBytes, StandardCharsets.UTF_8);
                        complete = true;
                    }
                }
            }
        }

        @Override
        public void reset()
        {
            super.reset();
            state = State.STATUS;
            valueLength = 0;
        }
    }

    private static final class ByteBufferReader
    {
        private static final int COMPACT_THRESHOLD = 1024;

        private Buffer buffer = Buffer.buffer();
        private int readIndex;

        void append(Buffer chunk)
        {
            buffer.appendBuffer(chunk);
            compactIfNeeded();
        }

        boolean has(int bytes)
        {
            return buffer.length() - readIndex < bytes;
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

        /**
         * Bellek şişmesini önlemek için okunan verileri temizler.
         */
        private void compactIfNeeded()
        {
            if (readIndex > COMPACT_THRESHOLD) {
                compact();
            }
        }

        private void compact()
        {
            if (readIndex > 0 && readIndex < buffer.length()) {
                buffer = buffer.getBuffer(readIndex, buffer.length());
                readIndex = 0;
            } else if (readIndex >= buffer.length()) {
                buffer = Buffer.buffer();
                readIndex = 0;
            }
        }

        void reset()
        {
            buffer = Buffer.buffer();
            readIndex = 0;
        }
    }

    private static final class PooledConnection
    {
        final NetSocket socket;
        private final AtomicReference<Promise<?>> inFlight = new AtomicReference<>();
        volatile boolean closed;

        private PooledConnection(NetSocket socket)
        {
            this.socket = socket;
        }

        boolean register(Promise<?> promise)
        {
            return inFlight.compareAndSet(null, promise);
        }

        void clear(Promise<?> promise)
        {
            inFlight.compareAndSet(promise, null);
        }

        Promise<?> clearInFlight()
        {
            return inFlight.getAndSet(null);
        }
    }
}
