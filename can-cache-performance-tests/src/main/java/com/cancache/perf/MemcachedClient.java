package com.cancache.perf;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/** The wire protocol is byte-counted: values may contain CRLF, NUL and non-ASCII bytes. */
final class MemcachedClient implements AutoCloseable {
    private static final ScheduledThreadPoolExecutor DEADLINES = new ScheduledThreadPoolExecutor(1, task -> {
        Thread thread = new Thread(task, "performance-io-deadlines");
        thread.setDaemon(true);
        return thread;
    });
    static { DEADLINES.setRemoveOnCancelPolicy(true); }
    private final Socket socket;
    private final int requestTimeoutMillis;
    private final InputStream input;
    private final BufferedOutputStream output;
    private final byte[] readBuffer;

    MemcachedClient(Config config) throws IOException {
        this(config, new Socket());
    }

    MemcachedClient(Config config, Socket socket) throws IOException {
        this.socket = socket;
        this.requestTimeoutMillis = config.readTimeoutMillis();
        try {
            socket.connect(new InetSocketAddress(config.host(), config.port()), config.connectTimeoutMillis());
            socket.setSoTimeout(config.readTimeoutMillis());
            socket.setTcpNoDelay(true);
            input = new BufferedInputStream(socket.getInputStream(), 65536);
            output = new BufferedOutputStream(socket.getOutputStream(), 65536);
            readBuffer = new byte[config.payloadSize()];
        } catch (IOException | RuntimeException e) {
            socket.close();
            throw e;
        }
    }

    void set(String key, byte[] value, int ttl) throws IOException {
        try (Deadline ignored = new Deadline()) {
            command("set " + key + " 0 " + ttl + " " + value.length);
            output.write(value);
            output.write('\r');
            output.write('\n');
            output.flush();
            expect(input, "STORED");
        }
    }

    void get(String key, byte[] expected) throws IOException {
        try (Deadline ignored = new Deadline()) {
            command("get " + key);
            output.flush();
            verifyGet(input, key, expected, readBuffer);
        }
    }

    private void command(String command) throws IOException {
        output.write(command.getBytes(StandardCharsets.US_ASCII));
        output.write('\r');
        output.write('\n');
    }

    static void verifyGet(InputStream input, String key, byte[] expected, byte[] buffer) throws IOException {
        expect(input, "VALUE " + key + " 0 " + expected.length);
        int count = input.readNBytes(buffer, 0, expected.length);
        if (count != expected.length) throw new EOFException("Truncated GET payload: " + count + "/" + expected.length);
        if (input.read() != '\r' || input.read() != '\n') throw new IOException("GET payload missing CRLF");
        expect(input, "END");
        if (!Arrays.equals(expected, 0, expected.length, buffer, 0, count))
            throw new IOException("GET payload mismatch for " + key);
    }

    static String line(InputStream input) throws IOException {
        ByteArrayOutputStream line = new ByteArrayOutputStream();
        for (int i = 0; i < 1024; i++) {
            int b = input.read();
            if (b == -1) throw new EOFException("Connection closed before response line");
            if (b == '\r') {
                if (input.read() != '\n') throw new IOException("Response line missing LF");
                return line.toString(StandardCharsets.US_ASCII);
            }
            if (b == '\n') throw new IOException("Response line has bare LF");
            line.write(b);
        }
        throw new IOException("Response line exceeds 1024 bytes");
    }

    static void expect(InputStream input, String expected) throws IOException {
        String actual = line(input);
        if (!expected.equals(actual)) throw new IOException("Expected '" + expected + "', received '" + actual + "'");
    }

    /** SO_TIMEOUT alone cannot interrupt a blocked write or a peer sending one byte at a time. */
    private final class Deadline implements AutoCloseable {
        private final AtomicInteger state = new AtomicInteger(); // 0 active, 1 complete, 2 expired
        private final ScheduledFuture<?> task = DEADLINES.schedule(() -> {
            if (state.compareAndSet(0, 2)) {
                try { socket.close(); } catch (IOException ignored) { }
            }
        }, requestTimeoutMillis, TimeUnit.MILLISECONDS);

        @Override public void close() throws SocketTimeoutException {
            boolean completed = state.compareAndSet(0, 1);
            task.cancel(false);
            if (!completed) throw new SocketTimeoutException("Request exceeded " + requestTimeoutMillis + " ms");
        }
    }

    @Override public void close() throws IOException { socket.close(); }
}
