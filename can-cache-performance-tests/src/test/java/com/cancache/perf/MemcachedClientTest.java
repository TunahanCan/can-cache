package com.cancache.perf;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.time.Duration;
import java.util.concurrent.Executors;

import static org.junit.jupiter.api.Assertions.*;

class MemcachedClientTest {
    @Test void consumesExactlyTheDeclaredBinaryPayloadEvenWhenReadsAreFragmented() throws Exception {
        byte[] value = {0, '\r', '\n', (byte) 0xff, 'E', 'N', 'D', '\r', '\n'};
        ByteArrayOutputStream response = new ByteArrayOutputStream();
        response.write("VALUE key 0 9\r\n".getBytes(StandardCharsets.US_ASCII));
        response.write(value);
        response.write("\r\nEND\r\nSTORED\r\n".getBytes(StandardCharsets.US_ASCII));
        InputStream fragmented = new FilterInputStream(new ByteArrayInputStream(response.toByteArray())) {
            @Override public int read(byte[] bytes, int offset, int length) throws IOException {
                return super.read(bytes, offset, Math.min(1, length));
            }
        };
        MemcachedClient.verifyGet(fragmented, "key", value, new byte[value.length]);
        assertEquals("STORED", MemcachedClient.line(fragmented), "Next response must remain untouched");
    }

    @Test void rejectsMissWrongKeyWrongFlagsWrongLengthCorruptionAndBadTerminators() {
        for (String response : new String[]{"END\r\n", "VALUE other 0 3\r\nabc\r\nEND\r\n",
                "VALUE key 1 3\r\nabc\r\nEND\r\n", "VALUE key 0 4\r\nabc\r\nEND\r\n",
                "VALUE key 0 3\r\nabx\r\nEND\r\n", "VALUE key 0 3\r\nab",
                "VALUE key 0 3\r\nabc\nEND\r\n", "VALUE key 0 3\r\nabc\r\nNOPE\r\n"}) {
            assertThrows(IOException.class, () -> MemcachedClient.verifyGet(stream(response), "key", "abc".getBytes(), new byte[3]), response);
        }
    }

    @Test void rejectsUnboundedOrNonCrlfHeaders() {
        for (String response : new String[]{"STORED\n", "STORED\rx", "STORED", "x".repeat(1025) + "\r\n"})
            assertThrows(IOException.class, () -> MemcachedClient.line(stream(response)));
    }

    @Test void aPeerThatAcceptsButDoesNotReadCannotBlockWritesForever() throws Exception {
        try (ServerSocket listener = new ServerSocket();
             var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            listener.setReceiveBufferSize(1024);
            listener.bind(new InetSocketAddress("127.0.0.1", 0));
            var accepted = executor.submit(listener::accept);
            Socket socket = new Socket();
            socket.setSendBufferSize(1024);
            Config config = Config.parse("--port", "" + listener.getLocalPort(), "--value-size", "1048576",
                    "--read-timeout-ms", "150");
            try (MemcachedClient client = new MemcachedClient(config, socket);
                 Socket peer = accepted.get()) {
                assertTimeoutPreemptively(Duration.ofSeconds(2), () -> {
                    long started = System.nanoTime();
                    assertThrows(IOException.class, () -> client.set("blocked", new byte[1048576], 60));
                    assertTrue(System.nanoTime() - started < 1_500_000_000L, "Write deadline must close the socket");
                });
            }
        }
    }

    private static InputStream stream(String text) { return new ByteArrayInputStream(text.getBytes(StandardCharsets.US_ASCII)); }
}
