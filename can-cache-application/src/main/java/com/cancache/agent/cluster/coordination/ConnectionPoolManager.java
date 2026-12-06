package com.cancache.agent.cluster.coordination;

import java.io.IOException;
import java.util.HashSet;
import java.util.Set;

/** Owns coordination pools for current members and joins in progress. */
final class ConnectionPoolManager implements AutoCloseable {
    private final Set<SocketConnectionPool> pools = new HashSet<>();
    private final int poolSize;
    private final int connectTimeoutMillis;
    private boolean closed;

    ConnectionPoolManager(int poolSize, int connectTimeoutMillis) {
        this.poolSize = poolSize;
        this.connectTimeoutMillis = connectTimeoutMillis;
    }

    synchronized SocketConnectionPool open(String host, int port) throws IOException {
        if (closed) {
            throw new IOException("Connection pool manager is closed");
        }
        SocketConnectionPool pool = new SocketConnectionPool(host, port, poolSize, connectTimeoutMillis);
        pools.add(pool);
        return pool;
    }

    synchronized void retire(SocketConnectionPool pool) {
        if (pools.remove(pool)) {
            pool.close();
        }
    }

    synchronized void reapIdleConnections() {
        pools.forEach(SocketConnectionPool::reapIdleConnections);
    }

    @Override
    public synchronized void close() {
        closed = true;
        pools.forEach(SocketConnectionPool::close);
        pools.clear();
    }
}
