package com.cancache.agent.integration;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.*;

/** Explicit opt-in because flush_all also removes data written by other applications. */
@Tag("destructive")
class FlushIntegrationTest extends IntegrationTestSupport {
    @Test
    void immediateFlushInvalidatesDataOnEveryNode() throws Exception {
        String key = key("flush-now");
        try (CanCacheClient client = agentClient()) {
            assertEquals("STORED", client.set(key, 0, TTL, "value"));
            assertEquals("OK", client.flushAll());
        }
        for (var node : IntegrationEnvironment.nodes()) {
            try (CanCacheClient client = IntegrationEnvironment.connect(node.cache())) {
                assertTrue(client.getValue(key).isEmpty(), node.address());
            }
        }
    }

    @Test
    void delayedFlushKeepsDataUntilDeadlineThenInvalidates() throws Exception {
        String key = key("flush-later");
        String freshKey = key("after-flush-deadline");
        var nodes = IntegrationEnvironment.nodes();
        try (var issuer = IntegrationEnvironment.connect(nodes.getFirst().cache());
             var reader = IntegrationEnvironment.connect(nodes.get(1).cache())) {
            assertEquals("STORED", issuer.set(key, 0, TTL, "value"));
            assertEquals("OK", issuer.flushAll(Duration.ofSeconds(1)));
            assertValue(reader, key, "value");
            IntegrationEnvironment.await("delayed flush at a different node", Duration.ofSeconds(5),
                    () -> assertTrue(reader.getValue(key).isEmpty()));
            assertEquals("STORED", reader.set(freshKey, 0, TTL, "fresh"));
            assertValue(issuer, freshKey, "fresh");
        }
        for (var node : IntegrationEnvironment.nodes()) {
            try (CanCacheClient client = IntegrationEnvironment.connect(node.cache())) {
                assertTrue(client.getValue(key).isEmpty(), node.address());
                assertValue(client, freshKey, "fresh");
            }
        }
    }
}
