package com.cancache.perf;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.BufferedInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.*;

class LoadTestTest {
    @TempDir Path directory;

    @Test void exercisesPersistentSocketsReconnectsWarmupMixAndByteAccounting() throws Exception {
        try (FakeCache cache = new FakeCache(0)) {
            Path result = directory.resolve("nested/success.json");
            Config config = Config.parse("--port", "" + cache.port(), "--workers", "2", "--keys", "2",
                    "--value-size", "64", "--duration", "2", "--warmup", "0.1", "--reconnect-every", "7",
                    "--target-gb", "0.0000064", "--result", result.toString());
            assertEquals(0, new LoadTest(config).run());
            String json = Files.readString(result);
            String measured = json.substring(json.indexOf("\"measurement\""));
            assertEquals(100, field(measured, "successfulSets"));
            assertTrue(field(measured, "successfulGets") >= 90);
            assertEquals(6_400, field(measured, "successfulSetPayloadBytes"));
            assertEquals(6_400, field(measured, "withinWindowSetPayloadBytes"));
            assertEquals(0, field(measured, "errors"));
            assertTrue(cache.connections.get() > 4, "Load must periodically reconnect after preparation");
            assertTrue(cache.sets.get() > 104, "Preparation and warmup SETs must not enter measurement totals");
            assertTrue(cache.values.size() <= 4, "The workload must reuse its bounded key pool");
            assertTrue(json.contains("\"passed\": true"));
        }
    }

    @Test void anAcknowledgementAfterDeadlineDoesNotSatisfyTarget() throws Exception {
        try (FakeCache cache = new FakeCache(50)) {
            Path result = directory.resolve("late.json");
            Config config = Config.parse("--port", "" + cache.port(), "--workers", "1", "--keys", "1",
                    "--value-size", "64", "--read-percent", "0", "--warmup", "0", "--duration", "0.02",
                    "--target-gb", "0.000000064", "--result", result.toString());
            assertEquals(1, new LoadTest(config).run());
            String json = Files.readString(result);
            String measured = json.substring(json.indexOf("\"measurement\""));
            assertEquals(64, field(measured, "successfulSetPayloadBytes"));
            assertEquals(0, field(measured, "withinWindowSetPayloadBytes"));
            assertEquals(1, field(measured, "lateCompletions"));
            assertTrue(json.contains("\"passed\": false"));
        }
    }

    @Test void unreachableTargetProducesFailedMachineReadableReport() throws Exception {
        int unused;
        try (ServerSocket reservation = new ServerSocket(0)) { unused = reservation.getLocalPort(); }
        Path result = directory.resolve("unreachable.json");
        Config config = Config.parse("--port", "" + unused, "--workers", "1", "--warmup", "0",
                "--duration", "0.01", "--result", result.toString());
        assertEquals(1, new LoadTest(config).run());
        String json = Files.readString(result);
        assertTrue(json.contains("Preparation/execution failed"));
        assertTrue(json.contains("\"passed\": false"));
    }

    private static long field(String json, String name) {
        var match = Pattern.compile("\"" + name + "\": (\\d+)").matcher(json);
        assertTrue(match.find(), "Missing " + name);
        return Long.parseLong(match.group(1));
    }

    /** A real TCP peer that splits responses; it is deliberately independent of the production client. */
    private static final class FakeCache implements AutoCloseable {
        private final ServerSocket listener = new ServerSocket(0);
        private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
        private final Set<Socket> sockets = ConcurrentHashMap.newKeySet();
        private final ConcurrentHashMap<String, byte[]> values = new ConcurrentHashMap<>();
        private final AtomicInteger connections = new AtomicInteger(), sets = new AtomicInteger();
        private final int setDelayMillis;

        FakeCache(int setDelayMillis) throws IOException {
            this.setDelayMillis = setDelayMillis;
            executor.submit(() -> {
                while (!listener.isClosed()) {
                    try {
                        Socket socket = listener.accept();
                        socket.setTcpNoDelay(true);
                        sockets.add(socket); connections.incrementAndGet();
                        executor.submit(() -> serve(socket));
                    } catch (IOException ignored) { break; }
                }
            });
        }
        int port() { return listener.getLocalPort(); }
        private void serve(Socket socket) {
            try (socket) {
                var input = new BufferedInputStream(socket.getInputStream());
                var output = socket.getOutputStream();
                while (!socket.isClosed()) {
                    StringBuilder line = new StringBuilder();
                    int b;
                    while ((b = input.read()) != '\r') {
                        if (b < 0) throw new EOFException();
                        line.append((char) b);
                    }
                    if (input.read() != '\n') throw new IOException("malformed command");
                    String[] fields = line.toString().split(" ");
                    if (fields[0].equals("set")) {
                        int length = Integer.parseInt(fields[4]);
                        byte[] value = input.readNBytes(length);
                        if (value.length != length || input.read() != '\r' || input.read() != '\n') throw new IOException("bad SET payload");
                        values.put(fields[1], value); sets.incrementAndGet();
                        if (setDelayMillis > 0) Thread.sleep(setDelayMillis);
                        output.write("STORED\r\n".getBytes(StandardCharsets.US_ASCII));
                    } else if (fields[0].equals("get")) {
                        byte[] value = values.get(fields[1]);
                        if (value == null) output.write("END\r\n".getBytes(StandardCharsets.US_ASCII));
                        else {
                            output.write(("VALUE " + fields[1] + " 0 " + value.length + "\r\n").getBytes(StandardCharsets.US_ASCII));
                            output.write(value, 0, value.length / 2);
                            output.write(value, value.length / 2, value.length - value.length / 2);
                            output.write("\r\nEND\r\n".getBytes(StandardCharsets.US_ASCII));
                        }
                    } else throw new IOException("unexpected request");
                    output.flush();
                }
            } catch (IOException | InterruptedException ignored) {
                // Client disconnect and test shutdown are expected.
            } finally { sockets.remove(socket); }
        }
        @Override public void close() throws Exception {
            listener.close();
            for (Socket socket : sockets) socket.close();
            executor.shutdownNow(); executor.close();
        }
    }
}
