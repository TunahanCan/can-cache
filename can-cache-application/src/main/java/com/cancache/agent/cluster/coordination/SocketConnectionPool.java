package com.cancache.agent.cluster.coordination;

import org.jboss.logging.Logger;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

/**
 * TCP soket bağlantılarını havuzlayan ve yeniden kullanan bileşen.
 * Bağlantılar ödünç alınır, kullanılır ve havuza iade edilir.
 * Sağlık kontrolü başarısız olan bağlantılar otomatik olarak kapatılır.
 */
public class SocketConnectionPool implements AutoCloseable {

    private static final Logger LOG = Logger.getLogger(SocketConnectionPool.class);

    private final String host;
    private final int port;
    private final int maxPoolSize;
    private final int connectTimeoutMillis;
    private final int socketTimeoutMillis;
    private final long maxIdleTimeNanos;
    private final long acquireTimeoutMillis;

    private final Deque<PooledSocket> idle = new ArrayDeque<>();
    private final Set<PooledSocket> borrowed = new HashSet<>();
    private final Semaphore connectionPermits;
    private volatile boolean closed;

    /**
     * Yeni bir connection pool oluşturur.
     *
     * @param host                Hedef host
     * @param port                Hedef port
     * @param maxPoolSize         Maksimum havuz boyutu
     * @param connectTimeoutMillis Bağlantı timeout süresi (ms)
     */
    public SocketConnectionPool(String host, int port, int maxPoolSize, int connectTimeoutMillis) {
        this(host, port, maxPoolSize, connectTimeoutMillis, 60_000L, Math.max(1000, connectTimeoutMillis));
    }

    SocketConnectionPool(String host, int port, int maxPoolSize, int connectTimeoutMillis,
                         long maxIdleTimeMillis, long acquireTimeoutMillis) {
        this.host = host;
        this.port = port;
        this.maxPoolSize = Math.max(1, maxPoolSize);
        this.connectTimeoutMillis = Math.max(100, connectTimeoutMillis);
        this.socketTimeoutMillis = (int) Math.clamp(2L * connectTimeoutMillis, 5000L, Integer.MAX_VALUE);
        this.maxIdleTimeNanos = TimeUnit.MILLISECONDS.toNanos(Math.max(1L, maxIdleTimeMillis));
        this.acquireTimeoutMillis = Math.max(1L, acquireTimeoutMillis);
        this.connectionPermits = new Semaphore(this.maxPoolSize, true);
    }

    /**
     * Havuzdan bir bağlantı alır veya yeni bağlantı oluşturur.
     *
     * @return Kullanılabilir PooledSocket
     * @throws IOException Bağlantı kurulamazsa
     */
    public PooledSocket acquire() throws IOException {
        if (!acquirePermit()) {
            throw new IOException("Timeout acquiring pooled connection");
        }

        boolean success = false;
        try {
            synchronized (this) {
                ensureOpen();
                reapIdleConnections();
                PooledSocket socket = idle.pollFirst();
                if (socket != null) {
                    borrowed.add(socket);
                    success = true;
                    return socket;
                }
            }
            PooledSocket socket = createNewConnection();
            synchronized (this) {
                if (closed) {
                    closeQuietly(socket);
                    ensureOpen();
                }
                borrowed.add(socket);
                success = true;
                return socket;
            }
        } finally {
            if (!success) connectionPermits.release();
        }
    }

    /** Returns a healthy connection to the pool it was borrowed from. */
    public synchronized void release(PooledSocket socket) {
        if (!borrowed.remove(socket)) return;

        if (isValid(socket)) {
            socket.markReturned();
            idle.addFirst(socket);
        } else {
            closeQuietly(socket);
        }
        connectionPermits.release();
    }

    /** Closes a connection without making it available for another request. */
    public synchronized void discard(PooledSocket socket) {
        if (!borrowed.remove(socket)) return;

        closeQuietly(socket);
        connectionPermits.release();
    }

    private PooledSocket createNewConnection() throws IOException {
        Socket socket = new Socket();
        try {
            socket.setTcpNoDelay(true);
            socket.setKeepAlive(true);
            socket.setSoTimeout(socketTimeoutMillis);
            socket.connect(new InetSocketAddress(host, port), connectTimeoutMillis);
            PooledSocket pooled = new PooledSocket(socket);
            socket = null;
            return pooled;
        } finally {
            if (socket != null) closeRawSocket(socket);
        }
    }

    private void ensureOpen() throws IOException {
        if (closed) {
            throw new IOException("Connection pool is closed");
        }
    }

    private boolean acquirePermit() throws IOException {
        long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(acquireTimeoutMillis);
        while (true) {
            ensureOpen();

            long remainingNanos = deadlineNanos - System.nanoTime();
            if (remainingNanos <= 0L) {
                return false;
            }

            long waitNanos = Math.min(remainingNanos, TimeUnit.MILLISECONDS.toNanos(50));
            try {
                if (connectionPermits.tryAcquire(waitNanos, TimeUnit.NANOSECONDS)) {
                    return true;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("Interrupted while waiting for connection", e);
            }
        }
    }

    synchronized void reapIdleConnections() {
        long now = System.nanoTime();
        idle.removeIf(socket -> {
            if (isValid(socket) && now - socket.lastUsedNanos < maxIdleTimeNanos) {
                return false;
            }
            closeQuietly(socket);
            return true;
        });
    }

    private static boolean isValid(PooledSocket pooled) {
        Socket socket = pooled.socket();
        return !socket.isClosed() && socket.isConnected()
                && !socket.isInputShutdown() && !socket.isOutputShutdown();
    }

    private void closeQuietly(PooledSocket pooled) {
        if (pooled != null) {
            try {
                pooled.close();
            } catch (Exception e) {
                LOG.debugf(e, "Error closing pooled connection to %s:%d", host, port);
            }
        }
    }

    private void closeRawSocket(Socket socket) {
        try {
            socket.close();
        } catch (IOException e) {
            LOG.debugf(e, "Error closing socket to %s:%d", host, port);
        }
    }

    public synchronized PoolStats getStats() {
        return new PoolStats(idle.size() + borrowed.size(), borrowed.size(), idle.size(), maxPoolSize);
    }

    public String getHost() {
        return host;
    }

    public int getPort() {
        return port;
    }

    @Override
    public synchronized void close() {
        if (closed) return;
        closed = true;
        idle.forEach(this::closeQuietly);
        idle.clear();
        borrowed.forEach(this::closeQuietly);
        borrowed.clear();
    }

    /**
     * Havuzlanmış soket wrapper'ı.
     */
    public static final class PooledSocket implements AutoCloseable {
        private final Socket socket;
        private final DataInputStream in;
        private final DataOutputStream out;
        private long lastUsedNanos;

        PooledSocket(Socket socket) throws IOException {
            this.socket = socket;
            this.in = new DataInputStream(new BufferedInputStream(socket.getInputStream(), 8192));
            this.out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream(), 8192));
            markReturned();
        }

        public Socket socket() {
            return socket;
        }

        public DataInputStream in() {
            return in;
        }

        public DataOutputStream out() {
            return out;
        }

        public void flush() throws IOException {
            out.flush();
        }

        private void markReturned() {
            lastUsedNanos = System.nanoTime();
        }

        @Override
        public void close() throws IOException {
            socket.close();
        }
    }

    /**
     * Havuz istatistikleri.
     */
    public record PoolStats(
            int totalConnections,
            int activeConnections,
            int idleConnections,
            int maxPoolSize
    ) {
        @Override
        public String toString() {
            return String.format("PoolStats[total=%d, active=%d, idle=%d, max=%d]",
                    totalConnections, activeConnections, idleConnections, maxPoolSize);
        }
    }
}
