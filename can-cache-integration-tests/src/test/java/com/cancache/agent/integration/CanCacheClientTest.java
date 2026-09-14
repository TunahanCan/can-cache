package com.cancache.agent.integration;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/** Self-contained wire checks ensure an incorrect harness cannot report a successful integration result. */
class CanCacheClientTest {
    @Test
    void sendsUtf8ByteLengthAndPayloadInOneCompleteStorageFrame() throws Exception {
        String value = "Türkçe 🚀";
        byte[] payload = value.getBytes(StandardCharsets.UTF_8);
        try (Peer peer = new Peer(socket -> {
            byte[] expected = ("set sample 7 30 " + payload.length + "\r\n" + value + "\r\n").getBytes(StandardCharsets.UTF_8);
            assertArrayEquals(expected, socket.getInputStream().readNBytes(expected.length));
            socket.getOutputStream().write("STORED\r\n".getBytes(StandardCharsets.US_ASCII));
        }); CanCacheClient client = peer.client()) {
            assertEquals("STORED", client.set("sample", 7, 30, value));
            peer.verify();
        }
    }

    @Test
    void readsFragmentedBinaryValueWithEmbeddedProtocolTerminators() throws Exception {
        try (Peer peer = new Peer(socket -> {
            socket.getInputStream().readNBytes("get sample\r\n".length());
            byte[] response = "VALUE sample 9 8\r\na\r\nEND\r\n\r\nEND\r\n".getBytes(StandardCharsets.US_ASCII);
            for (byte b : response) { socket.getOutputStream().write(b); socket.getOutputStream().flush(); }
        }); CanCacheClient client = peer.client()) {
            CanCacheClient.CacheValue value = client.getValue("sample").orElseThrow();
            assertArrayEquals("a\r\nEND\r\n".getBytes(StandardCharsets.US_ASCII), value.data());
            assertEquals(9, value.flags());
            peer.verify();
        }
    }

    @Test
    void rejectsTruncatedPayloadInsteadOfReportingAHit() throws Exception {
        try (Peer peer = new Peer(socket -> {
            socket.getInputStream().readNBytes("get sample\r\n".length());
            socket.getOutputStream().write("VALUE sample 0 12\r\nshort".getBytes(StandardCharsets.US_ASCII));
        }); CanCacheClient client = peer.client()) {
            assertThrows(IOException.class, () -> client.getValue("sample"));
            peer.verify();
        }
    }

    @Test
    void rejectsUnrequestedKeysAndOversizedResponseLengths() throws Exception {
        for (String response : new String[]{"VALUE wrong 0 1\r\na\r\nEND\r\n", "VALUE sample 0 2147483647\r\n"}) {
            try (Peer peer = new Peer(socket -> {
                socket.getInputStream().readNBytes("get sample\r\n".length());
                socket.getOutputStream().write(response.getBytes(StandardCharsets.US_ASCII));
            }); CanCacheClient client = peer.client()) {
                assertThrows(IOException.class, () -> client.getValue("sample"));
                peer.verify();
            }
        }
    }

    @Test
    void parsesLabelledPrometheusSamplesWithoutMatchingOtherMetricNames() {
        String body = "# HELP cache_misses_total a counter\n"
                + "cache_misses_total{node_id=\"n1\"} 4\n"
                + "cache_misses_total{node_id=\"n2\"} 2.5e1\n"
                + "other_cache_misses_total 1000\n";
        assertEquals(29, MetricsEndpointIntegrationTest.sampleSum(body, "cache_misses_total"));
        assertThrows(AssertionError.class, () -> MetricsEndpointIntegrationTest.sampleSum(body, "missing"));
    }

    private static final class Peer implements AutoCloseable {
        private final ServerSocket server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
        private final ExecutorService executor = Executors.newSingleThreadExecutor();
        private final Future<?> interaction;

        Peer(Exchange exchange) throws IOException {
            server.setSoTimeout(5000);
            interaction = executor.submit(() -> {
                try (Socket socket = server.accept()) {
                    socket.setSoTimeout(5000);
                    exchange.run(socket);
                    return null;
                }
            });
        }

        CanCacheClient client() throws IOException {
            return CanCacheClient.connect(server.getInetAddress().getHostAddress(), server.getLocalPort(), Duration.ofSeconds(5));
        }
        void verify() throws Exception { interaction.get(5, TimeUnit.SECONDS); }
        @Override public void close() throws Exception {
            server.close();
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @FunctionalInterface private interface Exchange { void run(Socket socket) throws Exception; }
}
