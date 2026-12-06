package com.cancache.agent.cluster.coordination;

import com.cancache.agent.constants.NodeProtocol;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.net.NetClient;
import io.vertx.core.net.NetSocket;
import org.junit.jupiter.api.Test;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class RemoteNodeLifecycleTest {
    @Test
    void aWaitingBorrowerConnectsWhenTheOnlySocketCloses() throws Exception {
        FakeTransport first = new FakeTransport();
        FakeTransport replacement = new FakeTransport();
        first.replacement = replacement;
        first.connect.complete(first.socket);
        replacement.connect.complete(replacement.socket);
        try (RemoteNode remote = first.remote()) {
            CompletableFuture<String> firstResult = new CompletableFuture<>();
            Thread.startVirtualThread(() -> get(remote, firstResult));
            first.writeStarted.get(1, TimeUnit.SECONDS);

            CompletableFuture<String> nextResult = new CompletableFuture<>();
            Thread nextBorrower = Thread.startVirtualThread(() -> get(remote, nextResult));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
            while (nextBorrower.getState() != Thread.State.TIMED_WAITING && System.nanoTime() < deadline) {
                Thread.sleep(1);
            }
            assertEquals(Thread.State.TIMED_WAITING, nextBorrower.getState());

            first.socket.close();
            assertThrows(ExecutionException.class, () -> firstResult.get(1, TimeUnit.SECONDS));
            replacement.writeStarted.get(1, TimeUnit.SECONDS);
            replacement.dataHandler.get().handle(Buffer.buffer().appendByte(NodeProtocol.RESP_MISS));
            assertNull(nextResult.get(1, TimeUnit.SECONDS));
            assertEquals(2, first.connectCalls.get());
        }
    }

    private static void get(RemoteNode remote, CompletableFuture<String> result) {
        try {
            result.complete(remote.get("key"));
        } catch (Throwable error) {
            result.completeExceptionally(error);
        }
    }

    @Test
    void oversizedResponseIsRejectedBeforeWaitingForItsPayload() throws Exception {
        FakeTransport transport = new FakeTransport();
        transport.connect.complete(transport.socket);
        try (RemoteNode remote = transport.remote()) {
            CompletableFuture<String> result = new CompletableFuture<>();
            Thread.startVirtualThread(() -> {
                try {
                    result.complete(remote.get("key"));
                } catch (Throwable error) {
                    result.completeExceptionally(error);
                }
            });
            transport.writeStarted.get(1, TimeUnit.SECONDS);
            transport.dataHandler.get().handle(Buffer.buffer().appendByte(NodeProtocol.RESP_HIT)
                    .appendInt(Integer.MAX_VALUE));

            ExecutionException failure = assertThrows(ExecutionException.class,
                    () -> result.get(1, TimeUnit.SECONDS));
            assertTrue(failure.getCause().getCause().getMessage().contains("exceeds allowed range"));
            transport.socketClosed.get(1, TimeUnit.SECONDS);
            assertEquals(1, remote.getFailedRequests());
        }
    }

    @Test
    void closesAConnectionThatArrivesAfterConnectTimeout() throws Exception {
        FakeTransport transport = new FakeTransport();
        try (RemoteNode remote = transport.remote()) {
            assertThrows(IllegalStateException.class, () -> remote.get("key"));
            assertEquals(0, remote.getOpenConnections());

            transport.connect.complete(transport.socket);

            transport.socketClosed.get(1, TimeUnit.SECONDS);
            assertEquals(0, remote.getIdleConnections());
        }
    }

    @Test
    void closesAConnectionThatArrivesAfterTheCallerIsInterrupted() throws Exception {
        FakeTransport transport = new FakeTransport();
        try (RemoteNode remote = transport.remote()) {
            CompletableFuture<Throwable> result = new CompletableFuture<>();
            Thread caller = Thread.startVirtualThread(() -> {
                try {
                    remote.get("key");
                    result.complete(null);
                } catch (Throwable error) {
                    result.complete(error);
                }
            });
            transport.connectStarted.get(1, TimeUnit.SECONDS);
            caller.interrupt();
            assertInstanceOf(IllegalStateException.class, result.get(1, TimeUnit.SECONDS));

            transport.connect.complete(transport.socket);

            transport.socketClosed.get(1, TimeUnit.SECONDS);
            assertEquals(0, remote.getOpenConnections());
        }
    }

    @Test
    void shutdownFailsAnInFlightRequestWithoutWaitingForItsTimeout() throws Exception {
        FakeTransport transport = new FakeTransport();
        transport.connect.complete(transport.socket);
        try (RemoteNode remote = transport.remote()) {
            CompletableFuture<String> result = new CompletableFuture<>();
            Thread.startVirtualThread(() -> {
                try {
                    result.complete(remote.get("key"));
                } catch (Throwable error) {
                    result.completeExceptionally(error);
                }
            });
            transport.writeStarted.get(1, TimeUnit.SECONDS);

            remote.close();

            ExecutionException failure = assertThrows(ExecutionException.class,
                    () -> result.get(1, TimeUnit.SECONDS));
            assertInstanceOf(IllegalStateException.class, failure.getCause());
            assertEquals(0, remote.getActiveRequests());
            assertEquals(0, remote.getOpenConnections());
            assertEquals(1, remote.getFailedRequests());
        }
    }

    @Test
    void shutdownDoesNotBlockTheVertxEventLoop() throws Exception {
        FakeTransport transport = new FakeTransport();
        transport.closeResult = Promise.promise();
        Vertx eventLoop = Vertx.vertx();
        try (RemoteNode remote = transport.remote()) {
            CompletableFuture<Void> returned = new CompletableFuture<>();
            eventLoop.runOnContext(ignored -> {
                remote.close();
                returned.complete(null);
            });
            try {
                returned.get(1, TimeUnit.SECONDS);
                assertFalse(transport.closeResult.future().isComplete());
            } finally {
                // Also release the loop when checking the old blocking behavior.
                transport.closeResult.tryComplete();
            }
        } finally {
            eventLoop.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void synchronousCommandsRejectEventLoopCallersBeforeOpeningAConnection() throws Exception {
        FakeTransport transport = new FakeTransport();
        Vertx eventLoop = Vertx.vertx();
        try (RemoteNode remote = transport.remote()) {
            CompletableFuture<Throwable> result = new CompletableFuture<>();
            eventLoop.runOnContext(ignored -> {
                try {
                    remote.get("key");
                    result.complete(null);
                } catch (Throwable error) {
                    result.complete(error);
                }
            });
            Throwable failure = result.get(1, TimeUnit.SECONDS);
            assertInstanceOf(IllegalStateException.class, failure);
            assertTrue(failure.getMessage().contains("worker or virtual thread"));
            assertEquals(0, transport.connectCalls.get());
        } finally {
            eventLoop.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    /** Controllable I/O completions let these tests reproduce cancellation races without sleeps. */
    private static final class FakeTransport {
        final Promise<NetSocket> connect = Promise.promise();
        final CompletableFuture<Void> connectStarted = new CompletableFuture<>();
        final CompletableFuture<Void> writeStarted = new CompletableFuture<>();
        final CompletableFuture<Void> socketClosed = new CompletableFuture<>();
        final AtomicInteger connectCalls = new AtomicInteger();
        final AtomicReference<Handler<Buffer>> dataHandler = new AtomicReference<>();
        final AtomicReference<Handler<Void>> closeHandler = new AtomicReference<>();
        FakeTransport replacement;
        Promise<Void> closeResult;
        final NetSocket socket = proxy(NetSocket.class, (instance, method, arguments) -> {
            return switch (method.getName()) {
                case "closeHandler" -> {
                    @SuppressWarnings("unchecked") Handler<Void> handler = (Handler<Void>) arguments[0];
                    closeHandler.set(handler);
                    yield instance;
                }
                case "handler" -> {
                    @SuppressWarnings("unchecked") Handler<Buffer> handler = (Handler<Buffer>) arguments[0];
                    dataHandler.set(handler);
                    yield instance;
                }
                case "exceptionHandler", "pause", "resume" -> instance;
                case "write" -> {
                    writeStarted.complete(null);
                    yield Future.succeededFuture();
                }
                case "close" -> {
                    Handler<Void> handler = closeHandler.getAndSet(null);
                    if (handler != null) handler.handle(null);
                    socketClosed.complete(null);
                    yield Future.succeededFuture();
                }
                default -> throw new UnsupportedOperationException(method.getName());
            };
        });

        RemoteNode remote() {
            NetClient client = proxy(NetClient.class, (instance, method, arguments) -> switch (method.getName()) {
                case "connect" -> {
                    int call = connectCalls.incrementAndGet();
                    connectStarted.complete(null);
                    yield call > 1 && replacement != null ? replacement.connect.future() : connect.future();
                }
                case "close" -> closeResult == null ? Future.succeededFuture() : closeResult.future();
                default -> throw new UnsupportedOperationException(method.getName());
            });
            Vertx vertx = proxy(Vertx.class, (instance, method, arguments) -> {
                if (method.getName().equals("createNetClient")) return client;
                throw new UnsupportedOperationException(method.getName());
            });
            return new RemoteNode("test", "127.0.0.1", 11212, 100, vertx, 1, 1);
        }
    }

    private static <T> T proxy(Class<T> type, InvocationHandler handler) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, handler));
    }
}
