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
        try (CanCacheClient client = agentClient()) {
            assertEquals("STORED", client.set(key, 0, TTL, "value"));
            assertEquals("OK", client.flushAll(Duration.ofSeconds(1)));
            assertValue(client, key, "value");
            IntegrationEnvironment.await("delayed flush", Duration.ofSeconds(5), () -> assertTrue(client.getValue(key).isEmpty()));
        }
        for (var node : IntegrationEnvironment.nodes()) {
            try (CanCacheClient client = IntegrationEnvironment.connect(node.cache())) {
                assertTrue(client.getValue(key).isEmpty(), node.address());
            }
        }
    }
}
