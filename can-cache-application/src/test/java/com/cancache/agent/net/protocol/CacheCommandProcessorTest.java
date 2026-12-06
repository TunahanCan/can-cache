package com.cancache.agent.net.protocol;

import com.cancache.agent.cluster.ClusterClient;
import com.cancache.agent.cluster.ConsistentHashRing;
import com.cancache.agent.cluster.FlushState;
import com.cancache.agent.cluster.HintedHandoffService;
import com.cancache.agent.cluster.Node;
import com.cancache.agent.cluster.ReplicaRecord;
import com.cancache.agent.codec.StringCodec;
import com.cancache.agent.core.StoredValueCodec;
import io.vertx.core.buffer.Buffer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

import static org.junit.jupiter.api.Assertions.*;

class CacheCommandProcessorTest
{
    private final ControllableNode node = new ControllableNode();
    private final ClusterClient cluster = createCluster(node);
    private final CacheCommandProcessor processor = new CacheCommandProcessor(cluster, 16, 3);

    @AfterEach
    void closeCluster()
    {
        cluster.close();
    }

    @Test
    void emptyNumericValueReturnsClientErrorAndAllowsFollowingCommand()
    {
        assertEquals("STORED\r\n", store("set empty 0 0 0", ""));
        assertEquals("CLIENT_ERROR cannot increment or decrement non-numeric value\r\n", command("incr empty 1"));
        assertEquals("CLIENT_ERROR cannot increment or decrement non-numeric value\r\n", command("decr empty 1"));
        assertEquals("VALUE empty 0 0\r\n\r\nEND\r\n", command("get empty"));
    }

    @Test
    void arithmeticNoreplySuppressesValueErrors()
    {
        store("set text 0 0 3", "abc");
        var action = assertInstanceOf(ImmediateCommand.class, processor.parseCommand("incr text 1 noreply"));
        var result = action.executor().get();
        assertTrue(result.keepAlive());
        assertNull(result.response());
    }

    @Test
    void incrementWrapsAtUnsigned64BitsAndPreservesFlagsAndExpiry()
    {
        var arithmetic = new CacheCommandProcessor(cluster, 64, 3);
        assertEquals("STORED\r\n", store(arithmetic, "set counter 7 60 20", "18446744073709551615"));
        var before = StoredValueCodec.decode(cluster.get("counter"));

        assertEquals("0\r\n", command(arithmetic, "incr counter 1"));
        var after = StoredValueCodec.decode(cluster.get("counter"));
        assertEquals(7, after.flags());
        assertEquals(before.expireAt(), after.expireAt());
        assertNotEquals(before.cas(), after.cas());
        assertEquals("18446744073709551615\r\n", command(arithmetic, "incr counter 18446744073709551615"));
        assertEquals("0\r\n", command(arithmetic, "decr counter 18446744073709551615"));
        assertEquals("0\r\n", command(arithmetic, "decr counter 1"));
    }

    @Test
    void arithmeticRejectsValuesAndDeltasOutsideUnsigned64BitsWithoutMutation()
    {
        var arithmetic = new CacheCommandProcessor(cluster, 64, 3);
        assertEquals("STORED\r\n", store(arithmetic, "set counter 0 0 2", "42"));
        assertEquals("CLIENT_ERROR invalid numeric delta\r\n", command(arithmetic, "incr counter 18446744073709551616"));
        assertEquals("VALUE counter 0 2\r\n42\r\nEND\r\n", command(arithmetic, "get counter"));
        assertEquals("STORED\r\n", store(arithmetic, "set counter 0 0 20", "18446744073709551616"));
        assertEquals("CLIENT_ERROR cannot increment or decrement non-numeric value\r\n", command(arithmetic, "decr counter 1"));
        var silent = assertInstanceOf(ImmediateCommand.class, arithmetic.parseCommand("incr counter 1 noreply"));
        assertNull(silent.executor().get().response());
        assertEquals("VALUE counter 0 20\r\n18446744073709551616\r\nEND\r\n", command(arithmetic, "get counter"));
    }

    @Test
    void replaceDoesNotRecreateAnEntryDeletedAfterItsInitialRead()
    {
        store("set key 0 0 3", "old");
        int writesBeforeReplace = node.unconditionalWrites;
        node.deleteAfterNextRead = true;

        assertEquals("NOT_STORED\r\n", store("replace key 0 0 3", "new"));
        assertEquals("END\r\n", command("get key"));
        assertEquals(writesBeforeReplace, node.unconditionalWrites);
    }

    @Test
    void replaceRetriesAgainstTheLatestCasAfterAConcurrentWrite()
    {
        store("set key 0 0 3", "old");
        node.conflictOnNextSwap = true;

        assertEquals("STORED\r\n", store("replace key 9 0 3", "new"));
        assertEquals(2, node.swapAttempts);
        assertEquals("VALUE key 9 3\r\nnew\r\nEND\r\n", command("get key"));
    }

    @Test
    void storageStrategiesPreserveConditionalAndConcatenationSemantics()
    {
        assertEquals("NOT_STORED\r\n", store("replace absent 0 0 1", "x"));
        assertEquals("STORED\r\n", store("AdD key 7 0 1", "b"));
        assertEquals("NOT_STORED\r\n", store("add key 0 0 1", "x"));
        assertEquals("STORED\r\n", store("append key 99 1 1", "c"));
        assertEquals("STORED\r\n", store("prepend key 99 1 1", "a"));
        assertEquals("VALUE key 7 3\r\nabc\r\nEND\r\n", command("GET key"));
        assertEquals(0, StoredValueCodec.decode(cluster.get("key")).expireAt());
        String[] header = command("gets key").split("\r\n")[0].split(" ");
        String token = header[4];
        assertEquals("STORED\r\n", store("cas key 8 0 1 " + token, "x"));
        assertEquals("EXISTS\r\n", store("cas key 8 0 1 " + token, "y"));
    }

    @Test
    void payloadValidationPreventsAnyCacheMutation()
    {
        var action = assertInstanceOf(StorageCommand.class, processor.parseCommand("set key 0 0 3"));
        assertEquals(5, action.pending().totalLength());
        assertTerminalError("CLIENT_ERROR bad data chunk\r\n", action.execute(Buffer.buffer("abcXX")));
        assertTerminalError("CLIENT_ERROR bad data chunk\r\n", action.execute(Buffer.buffer("a")));
        assertTrue(node.values.isEmpty());
    }

    @Test
    void storageLengthCannotOverflowItsCrlfFraming()
    {
        var largeProcessor = new CacheCommandProcessor(cluster, Integer.MAX_VALUE, 3);
        var action = assertInstanceOf(ImmediateCommand.class,
                largeProcessor.parseCommand("set key 0 0 2147483646"));
        assertTerminalError("CLIENT_ERROR bad data chunk\r\n", action.executor().get());
    }

    @Test
    void flagsRoundTripAsUnsigned32BitValues()
    {
        assertEquals("STORED\r\n", store("set high 2147483648 0 1", "a"));
        assertEquals("STORED\r\n", store("set max 4294967295 0 1", "b"));
        assertEquals("VALUE high 2147483648 1\r\na\r\nVALUE max 4294967295 1\r\nb\r\nEND\r\n",
                command("get high max"));
        for (String invalid : new String[]{"-1", "4294967296"}) {
            var action = assertInstanceOf(ImmediateCommand.class, processor.parseCommand("set bad " + invalid + " 0 1"));
            assertTerminalError("CLIENT_ERROR numeric value expected\r\n", action.executor().get());
        }
    }

    @Test
    void expirationDeadlineSurvivesWaitingForTheStorageBody() throws InterruptedException
    {
        long deadline = System.currentTimeMillis() / 1000 + 1;
        var action = assertInstanceOf(StorageCommand.class, processor.parseCommand("set absolute 0 " + deadline + " 1"));
        long untilExpired = deadline * 1000 - System.currentTimeMillis() + 10;
        if (untilExpired > 0) Thread.sleep(untilExpired);

        assertEquals("STORED\r\n", response(action.execute(Buffer.buffer("x\r\n"))));
        assertEquals("END\r\n", command("get absolute"));
        var stored = StoredValueCodec.decode(ReplicaRecord.decode(node.values.get("absolute")).value());
        assertEquals(deadline * 1000, stored.expireAt());
    }

    @Test
    void expirationOutsideProtocolRangeIsRejectedWithoutOverflow()
    {
        var storage = assertInstanceOf(ImmediateCommand.class, processor.parseCommand("set bad 0 9223372036854775807 1"));
        assertTerminalError("CLIENT_ERROR numeric value expected\r\n", storage.executor().get());
        assertEquals("CLIENT_ERROR numeric value expected\r\n", command("touch bad 4294967296"));
        assertEquals("CLIENT_ERROR numeric value expected\r\n", command("flush_all 4294967296"));
    }

    @Test
    void multiGetReturnsOneErrorWhenDistinctValuesExceedTheResponseBudget()
    {
        int itemBytes = 4 * 1024 * 1024;
        var largeProcessor = new CacheCommandProcessor(cluster, itemBytes, 3);
        String payload = "v".repeat(itemBytes);
        assertEquals("STORED\r\n", store(largeProcessor, "set first 0 0 " + itemBytes, payload));
        assertEquals("STORED\r\n", store(largeProcessor, "set second 0 0 " + itemBytes, payload));

        assertEquals("SERVER_ERROR multi-get response too large\r\n", command(largeProcessor, "get first second"));
        assertTrue(command(largeProcessor, "get first").startsWith("VALUE first 0 " + itemBytes));
        String keys = java.util.stream.IntStream.rangeClosed(1, 1025).mapToObj(i -> "key" + i)
                .collect(java.util.stream.Collectors.joining(" "));
        assertEquals("CLIENT_ERROR too many keys\r\n", command(largeProcessor, "get " + keys));
    }

    @Test
    void administrativeAndUnknownCommandsRemainCompatible()
    {
        assertEquals("ERROR\r\n", command("unsupported"));
        assertTrue(command("version").startsWith("VERSION "));
        store("set key 0 0 1", "x");
        assertTrue(command("stats").contains("STAT cmd_set 1\r\n"));
        assertEquals("OK\r\n", command("flush_all"));
        assertEquals("END\r\n", command("get key"));
        var quit = assertInstanceOf(ImmediateCommand.class, processor.parseCommand("quit"));
        assertFalse(quit.executor().get().keepAlive());
    }

    private String store(String line, String payload)
    {
        return store(processor, line, payload);
    }

    private String store(CacheCommandProcessor target, String line, String payload)
    {
        var action = assertInstanceOf(StorageCommand.class, target.parseCommand(line));
        return response(action.execute(Buffer.buffer(payload + "\r\n")));
    }

    private String command(String line)
    {
        return command(processor, line);
    }

    private String command(CacheCommandProcessor target, String line)
    {
        var action = assertInstanceOf(ImmediateCommand.class, target.parseCommand(line));
        return response(action.executor().get());
    }

    private String response(CommandResult result)
    {
        assertTrue(result.keepAlive());
        return result.response() == null ? null : result.response().toString(StandardCharsets.US_ASCII);
    }

    private void assertTerminalError(String expected, CommandResult result)
    {
        assertFalse(result.keepAlive());
        assertEquals(expected, result.response().toString(StandardCharsets.US_ASCII));
    }

    private static ClusterClient createCluster(Node<String, String> node)
    {
        var ring = new ConsistentHashRing<Node<String, String>>(Arrays::hashCode, 1);
        ring.addNode(node, node.id().getBytes(StandardCharsets.UTF_8));
        return new ClusterClient(ring, 1, StringCodec.UTF8, new HintedHandoffService(null), null,
                new ClusterClient.ReadRepairSettings(false, null, false));
    }

    /** Controlled interleavings exercise races through the real cluster without timing-dependent threads. */
    private static final class ControllableNode implements Node<String, String>
    {
        private final Map<String, String> values = new HashMap<>();
        private boolean deleteAfterNextRead;
        private boolean conflictOnNextSwap;
        private int unconditionalWrites;
        private int swapAttempts;

        @Override
        public String id()
        {
            return "protocol-test-node";
        }

        @Override
        public String get(String key)
        {
            String snapshot = values.get(key);
            if (deleteAfterNextRead) {
                deleteAfterNextRead = false;
                values.remove(key);
            }
            return snapshot;
        }

        @Override
        public boolean set(String key, String value, Duration ttl)
        {
            unconditionalWrites++;
            values.put(key, value);
            return true;
        }

        @Override
        public boolean delete(String key)
        {
            return values.remove(key) != null;
        }

        @Override
        public boolean compareAndSet(String key, String expected, String value, Duration ttl)
        {
            swapAttempts++;
            String current = values.get(key);
            if (conflictOnNextSwap && current != null) {
                conflictOnNextSwap = false;
                var stored = StoredValueCodec.decode(ReplicaRecord.liveValue(current));
                String conflictingValue = StoredValueCodec.encode(new StoredValueCodec.StoredValue(
                        stored.value(), stored.flags(), stored.cas() + 1, stored.expireAt()));
                values.put(key, ReplicaRecord.create(conflictingValue, null, ReplicaRecord.decode(current).revision()).encode());
                return false;
            }
            if (!Objects.equals(current, expected)) {
                return false;
            }
            values.put(key, value);
            return true;
        }

        @Override
        public boolean compareAndSwap(String key, String value, long expectedCas, Duration ttl)
        {
            throw new UnsupportedOperationException("Cluster admission uses exact-record compareAndSet");
        }

        @Override
        public void clear()
        {
            values.clear();
        }

        @Override
        public void installFlush(FlushState.Snapshot snapshot)
        {
            if (snapshot.active().equals(snapshot.latest())) clear();
        }
    }
}
