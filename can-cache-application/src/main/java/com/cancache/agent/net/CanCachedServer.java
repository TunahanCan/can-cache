package com.cancache.agent.net;

import com.cancache.agent.cluster.ClusterClient;
import com.cancache.agent.config.AppProperties;
import com.cancache.agent.core.CacheEngine;
import com.cancache.agent.net.protocol.CommandAction;
import com.cancache.agent.net.protocol.CommandResult;
import com.cancache.agent.net.protocol.ImmediateCommand;
import com.cancache.agent.net.protocol.CacheCommandProcessor;
import com.cancache.agent.net.protocol.StorageCommand;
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

import java.time.Duration;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * cancached text protokolünü taklit eden basit bir TCP sunucusudur. Quarkus uygulaması
 * ayağa kalktığında belirtilen port üzerinden bağlantıları kabul eder ve gelen komutları
 * {@link ClusterClient} aracılığıyla küme içindeki düğümlere yönlendirir.
 */

@Startup
@Singleton
public class CanCachedServer implements AutoCloseable
{
    private static final Logger LOG = Logger.getLogger(CanCachedServer.class);
    private static final byte[] CRLF = new byte[]{'\r', '\n'};
    private static final int BUFFER_COMPACT_THRESHOLD = 64 * 1024;
    private static final int MAX_COMMAND_LINE_BYTES = 64 * 1024;
    private static final Duration SHUTDOWN_GRACE = Duration.ofSeconds(5);
    private final Vertx vertx;
    private final AppProperties.Network networkConfig;
    private final CacheCommandProcessor commands;

    private volatile boolean running;
    private NetServer netServer;
    private WorkerExecutor commandExecutor;

    @Inject
    public CanCachedServer(Vertx vertx,
                           ClusterClient clusterClient,
                           AppProperties properties,
                           CacheEngine<String, String> localEngine)
    {
        this.vertx = Objects.requireNonNull(vertx, "vertx");
        this.networkConfig = Objects.requireNonNull(properties.network(), "networkConfig");
        var cancacheConfig = Objects.requireNonNull(properties.cancache(), "cancacheConfig");
        Objects.requireNonNull(localEngine, "localEngine");
        this.commands = new CacheCommandProcessor(clusterClient, cancacheConfig.maxItemSizeBytes(),
                cancacheConfig.maxCasRetries(), localEngine::liveItemCount);
    }

    @PostConstruct
    void start()
    {
        commandExecutor = vertx.createSharedWorkerExecutor("can-cache-commands",
                Math.max(1, networkConfig.workerThreads()));
        NetServerOptions options = new NetServerOptions()
                .setHost(networkConfig.host())
                .setPort(networkConfig.port())
                .setTcpNoDelay(true)
                .setReuseAddress(true)
                .setAcceptBacklog(Math.max(1, networkConfig.backlog()));

        netServer = vertx.createNetServer(options);
        netServer.connectHandler(this::onClientConnected);
        running = true;
        try {
            netServer.listen().toCompletionStage().toCompletableFuture().join();
        } catch (RuntimeException e) {
            running = false;
            commandExecutor.close();
            commandExecutor = null;
            netServer.close();
            throw new IllegalStateException("Failed to bind cancached port", e);
        }

        LOG.infof("cancached-compatible server listening on %s:%d", networkConfig.host(), netServer.actualPort());
    }

    private void onClientConnected(NetSocket socket)
    {
        if (!running) {
            socket.close();
            return;
        }
        commands.connectionOpened();

        ConnectionContext context = new ConnectionContext(socket);
        socket.shutdownHandler(v -> context.beginDrain());
        socket.closeHandler(v -> {
            context.onClosed();
            commands.connectionClosed();
        });
        socket.exceptionHandler(e -> {
            if (LOG.isDebugEnabled()) {
                LOG.debugf(e, "Client %s disconnected with error", socket.remoteAddress());
            }
            context.close();
        });
        socket.handler(context::handleData);
    }

    public int port()
    {
        return netServer != null ? netServer.actualPort() : networkConfig.port();
    }

    @PreDestroy
    @Override
    public synchronized void close()
    {
        running = false;
        if (netServer != null) {
            try {
                netServer.shutdown(SHUTDOWN_GRACE).toCompletionStage().toCompletableFuture().join();
            } catch (RuntimeException e) {
                LOG.debug("Failed to close net server", e);
            } finally {
                netServer = null;
            }
        }
        if (commandExecutor != null) {
            commandExecutor.close().toCompletionStage().toCompletableFuture().join();
            commandExecutor = null;
        }
    }

    private final class ConnectionContext
    {
        private final NetSocket socket;
        private Buffer buffer = Buffer.buffer();
        private int readOffset;
        private StorageCommand pendingStorage;
        private boolean closed;
        private boolean processing;

        private ConnectionContext(NetSocket socket)
        {
            this.socket = socket;
        }

        private void handleData(Buffer data)
        {
            if (closed || !running) return;
            buffer.appendBuffer(data);
            processBuffer();
        }

        private void beginDrain()
        {
            if (!processing) close();
        }

        private void onClosed()
        {
            closed = true;
            pendingStorage = null;
            buffer = Buffer.buffer();
            readOffset = 0;
        }

        private void processBuffer()
        {
            while (!closed && !processing && running)
            {
                if (pendingStorage != null)
                {
                    if (readableBytes() < pendingStorage.pending().totalLength()) return;
                    int payloadEnd = readOffset + pendingStorage.pending().totalLength();
                    Buffer payload = buffer.getBuffer(readOffset, payloadEnd);
                    readOffset = payloadEnd;
                    compactBufferIfNeeded();
                    StorageCommand command = pendingStorage;
                    pendingStorage = null;
                    executeCommand(() -> command.execute(payload));
                    return;
                }

                int lineEnd = indexOfCrlf();
                boolean awaitingFinalNewline = readableBytes() == MAX_COMMAND_LINE_BYTES + 1
                        && buffer.getByte(buffer.length() - 1) == '\r';
                if ((lineEnd < 0 && readableBytes() > MAX_COMMAND_LINE_BYTES && !awaitingFinalNewline)
                        || lineEnd - readOffset > MAX_COMMAND_LINE_BYTES) {
                    close(Buffer.buffer("CLIENT_ERROR command line too long\r\n"));
                    return;
                }
                if (lineEnd < 0) {
                    return;
                }
                String line = buffer.getString(readOffset, lineEnd);
                readOffset = lineEnd + CRLF.length;
                compactBufferIfNeeded();
                if (line.isEmpty()) {
                    continue;
                }

                CommandAction action = commands.parseCommand(line);
                if (action instanceof ImmediateCommand immediate) {
                    executeCommand(immediate.executor());
                    return;
                }
                if (action instanceof StorageCommand storage) {
                    pendingStorage = storage;
                    if (readableBytes() >= pendingStorage.pending().totalLength()) {
                        continue;
                    }
                }
                return;
            }
        }

        private void executeCommand(Supplier<CommandResult> executor)
        {
            processing = true;
            // One command and response in flight per connection bounds both the
            // input buffer and queued writes while preserving pipeline ordering.
            socket.pause();
            commandExecutor.executeBlocking(executor::get, false).onComplete(ar -> {
                if (closed) {
                    return;
                }
                if (ar.succeeded()) {
                    CommandResult result = ar.result();
                    if (result != null && result.response() != null && result.response().length() > 0) {
                        socket.write(result.response()).onComplete(written -> {
                            if (written.failed() || !result.keepAlive()) {
                                close();
                            } else {
                                continueReading();
                            }
                        });
                        return;
                    }
                    if (result != null && !result.keepAlive()) {
                        close();
                        return;
                    }
                } else {
                    if (LOG.isDebugEnabled()) {
                        LOG.debugf(ar.cause(), "Client %s disconnected with error", socket.remoteAddress());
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
            if (!running) {
                close();
                return;
            }
            processBuffer();
            if (!closed && !processing && running) {
                socket.resume();
            }
        }

        private int readableBytes()
        {
            return buffer.length() - readOffset;
        }

        private void compactBufferIfNeeded()
        {
            if (readOffset <= 0) {
                return;
            }
            int length = buffer.length();
            if (readOffset >= length) {
                buffer = Buffer.buffer();
                readOffset = 0;
                return;
            }
            if (readOffset >= BUFFER_COMPACT_THRESHOLD || readOffset > length / 2) {
                buffer = buffer.getBuffer(readOffset, length);
                readOffset = 0;
            }
        }

        private int indexOfCrlf()
        {
            int length = buffer.length();
            for (int i = readOffset; i < length - 1; i++) {
                if (buffer.getByte(i) == '\r' && buffer.getByte(i + 1) == '\n') {
                    return i;
                }
            }
            return -1;
        }

        private void close()
        {
            close(null);
        }

        private void close(Buffer finalResponse)
        {
            if (!closed) {
                closed = true;
                // Explicit close also fires the Vert.x shutdown handler. Disarm it when this connection is ready to end.
                socket.shutdownHandler(null);
                if (finalResponse == null) socket.end();
                else socket.end(finalResponse);
            }
        }
    }
}
