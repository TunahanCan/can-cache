package com.cancache.agent.integration;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.*;

class CanCacheProtocolIntegrationTest extends IntegrationTestSupport {
    @Test
    void storageMutationsPreserveFlagsAndOrdering() throws Exception {
        try (CanCacheClient client = agentClient()) {
            String key = key("mutations");
            assertEquals("NOT_STORED", client.replace(key, 3, TTL, "missing"));
            assertEquals("NOT_STORED", client.append(key, "missing"));
            assertEquals("NOT_STORED", client.prepend(key, "missing"));
            assertEquals("STORED", client.add(key, 3, TTL, "one"));
            assertEquals("NOT_STORED", client.add(key, 9, TTL, "duplicate"));
            assertEquals("STORED", client.replace(key, 7, TTL, "two"));
            assertEquals("STORED", client.append(key, "-tail"));
            assertEquals("STORED", client.prepend(key, "head-"));
            CanCacheClient.CacheValue actual = client.getValue(key).orElseThrow();
            assertEquals("head-two-tail", actual.asString());
            assertEquals(7, actual.flags());
            assertEquals("DELETED", client.delete(key));
            assertTrue(client.getValue(key).isEmpty());
            assertEquals("NOT_FOUND", client.delete(key));
        }
    }

    @Test
    void multiGetReturnsRequestedHitsInOrderAndGetsIncludesCas() throws Exception {
        try (CanCacheClient client = agentClient()) {
            String first = key("first"), second = key("second"), missing = key("missing");
            assertEquals("STORED", client.set(first, 123, TTL, "bir"));
            assertEquals("STORED", client.set(second, 321, TTL, "iki"));
            Map<String, CanCacheClient.CacheValue> actual = client.getValues(second, missing, first);
            assertEquals(List.of(second, first), List.copyOf(actual.keySet()));
            assertEquals("bir", actual.get(first).asString());
            assertEquals("iki", actual.get(second).asString());
            assertEquals(123, actual.get(first).flags());
            assertEquals(321, actual.get(second).flags());
            Map<String, CanCacheClient.CacheValue> withCas = client.gets(first, second, missing);
            assertEquals(2, withCas.size());
            withCas.values().forEach(value -> assertNotNull(value.cas()));
        }
    }

    @Test
    void casRejectsStaleAndMissingKeysAndChangesTokenOnlyOnSuccessfulWrite() throws Exception {
        try (CanCacheClient client = agentClient()) {
            String key = key("cas");
            assertEquals("STORED", client.set(key, 3, TTL, "v1"));
            long first = client.gets(key).get(key).cas();
            assertEquals("EXISTS", client.cas(key, 3, TTL, "bad", first + 1));
            assertValue(client, key, "v1");
            assertEquals(first, client.gets(key).get(key).cas());
            assertEquals("NOT_FOUND", client.cas(key("cas-missing"), 3, TTL, "bad", first));
            assertEquals("STORED", client.cas(key, 4, TTL, "v2", first));
            long second = client.gets(key).get(key).cas();
            assertNotEquals(first, second);
            assertEquals("EXISTS", client.cas(key, 5, TTL, "stale", first));
            assertEquals("STORED", client.cas(key, 6, TTL, "v3", second));
            assertValue(client, key, "v3");
            assertEquals(6, client.getValue(key).orElseThrow().flags());
        }
    }

    @Test
    void arithmeticHandlesUnderflowUnsignedOverflowMissingAndNonNumericValues() throws Exception {
        try (CanCacheClient client = agentClient()) {
            String counter = key("counter"), text = key("text");
            assertEquals("STORED", client.set(counter, 0, TTL, "42"));
            assertEquals("50", client.incr(counter, 8));
            assertEquals("45", client.decr(counter, 5));
            assertEquals("0", client.decr(counter, 100));
            assertEquals("NOT_FOUND", client.incr(key("missing-counter"), 1));
            assertEquals("STORED", client.set(text, 0, TTL, "abc"));
            assertEquals("CLIENT_ERROR cannot increment or decrement non-numeric value", client.incr(text, 1));
            assertEquals("STORED", client.set(counter, 0, TTL, "18446744073709551615"));
            assertEquals("0", client.incr(counter, 1));
        }
    }

    @Test
    void binaryUtf8EmptyAndOneMiBValuesRoundTripExactly() throws Exception {
        try (CanCacheClient client = agentClient()) {
            byte[] binary = new byte[1024 * 1024];
            new Random(4141).nextBytes(binary);
            List<byte[]> payloads = List.of(new byte[0], "Türkçe: ğüşöçıİ; 日本語; 🚀\r\nEND\r\n".getBytes(StandardCharsets.UTF_8), binary);
            for (int i = 0; i < payloads.size(); i++) {
                String key = key("payload-" + i);
                assertEquals("STORED", client.set(key, 100 + i, TTL, payloads.get(i)));
                CanCacheClient.CacheValue value = client.getValue(key).orElseThrow();
                assertArrayEquals(payloads.get(i), value.data());
                assertEquals(100 + i, value.flags());
            }
        }
    }

    @Test
    void relativeAbsoluteExpirationAndTouchKeepMemcachedSemantics() throws Exception {
        try (CanCacheClient client = agentClient()) {
            String relative = key("relative"), absolute = key("absolute"), touched = key("touch");
            assertEquals("STORED", client.set(relative, 0, 1, "expires"));
            assertValue(client, relative, "expires");
            IntegrationEnvironment.await("relative TTL", Duration.ofSeconds(5), () -> assertTrue(client.getValue(relative).isEmpty()));
            assertEquals("STORED", client.set(absolute, 0, Instant.now().minusSeconds(5).getEpochSecond(), "expired"));
            assertTrue(client.getValue(absolute).isEmpty());
            assertEquals("STORED", client.set(touched, 0, 1, "extended"));
            assertEquals("TOUCHED", client.touch(touched, 3));
            Thread.sleep(1200);
            assertValue(client, touched, "extended");
            IntegrationEnvironment.await("extended TTL", Duration.ofSeconds(5), () -> assertTrue(client.getValue(touched).isEmpty()));
            assertEquals("NOT_FOUND", client.touch(key("missing-touch"), 10));
        }
    }

    @Test
    void noreplyAndPipelinedCommandsPreserveResponseBoundaries() throws Exception {
        try (CanCacheClient client = agentClient()) {
            String key = key("pipeline");
            String commands = "set " + key + " 7 " + TTL + " 1 noreply\r\n1\r\n"
                    + "incr " + key + " 2 noreply\r\n"
                    + "touch " + key + ' ' + TTL + " noreply\r\n"
                    + "get " + key + "\r\nversion\r\n";
            client.writeRaw(commands.getBytes(StandardCharsets.US_ASCII));
            assertEquals("VALUE " + key + " 7 1", client.readLine());
            assertEquals("3", client.readLine());
            assertEquals("END", client.readLine());
            assertTrue(client.readLine().startsWith("VERSION "));
            client.writeRaw(("delete " + key + " noreply\r\nget " + key + "\r\n").getBytes(StandardCharsets.US_ASCII));
            assertEquals("END", client.readLine());
        }
    }

    @Test
    void fragmentedStorageHeaderAndPayloadAreReassembled() throws Exception {
        try (CanCacheClient client = agentClient()) {
            String key = key("fragmented");
            byte[] frame = ("set " + key + " 42 " + TTL + " 8\r\na\r\nEND\r\n\r\n").getBytes(StandardCharsets.US_ASCII);
            for (byte part : frame) client.writeRaw(new byte[]{part});
            assertEquals("STORED", client.readLine());
            assertArrayEquals("a\r\nEND\r\n".getBytes(StandardCharsets.US_ASCII), client.getValue(key).orElseThrow().data());
        }
    }

    @Test
    void invalidCommandsDoNotPoisonPersistentConnection() throws Exception {
        try (CanCacheClient client = agentClient()) {
            assertEquals("ERROR", client.command("definitely_unknown_command"));
            assertEquals("CLIENT_ERROR bad command line format", client.command("set incomplete"));
            String key = key("after-error");
            assertEquals("STORED", client.set(key, 0, TTL, "still-working"));
            assertValue(client, key, "still-working");
            assertTrue(client.version().startsWith("VERSION "));
        }
    }

    @Test
    void statsCountSuccessfulSetsHitsAndMisses() throws Exception {
        try (CanCacheClient client = agentClient()) {
            Map<String, String> before = client.stats();
            String key = key("stats");
            assertEquals("STORED", client.set(key, 0, TTL, "value"));
            assertValue(client, key, "value");
            assertTrue(client.getValue(key("stats-missing")).isEmpty());
            Map<String, String> after = client.stats();
            // Other clients may also use a preexisting local stack; counters must increase by at least our traffic.
            assertDelta(before, after, "cmd_set", 1);
            assertDelta(before, after, "cmd_get", 2);
            assertDelta(before, after, "get_hits", 1);
            assertDelta(before, after, "get_misses", 1);
            // curr_items describes local storage. An entry server can route a write to other nodes.
            boolean storedOnANode = false;
            for (var node : IntegrationEnvironment.nodes()) {
                try (var local = IntegrationEnvironment.connect(node.cache())) {
                    storedOnANode |= Long.parseLong(local.stats().get("curr_items")) >= 1;
                }
            }
            assertTrue(storedOnANode);
        }
    }

    private static void assertDelta(Map<String, String> before, Map<String, String> after, String metric, long minimum) {
        assertNotNull(before.get(metric), "Missing STAT " + metric);
        assertNotNull(after.get(metric), "Missing STAT " + metric);
        assertTrue(Long.parseLong(after.get(metric)) - Long.parseLong(before.get(metric)) >= minimum, metric);
    }
}
