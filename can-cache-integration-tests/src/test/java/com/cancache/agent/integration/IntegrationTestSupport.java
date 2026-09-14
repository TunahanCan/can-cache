package com.cancache.agent.integration;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;

@Tag("integration")
@Timeout(180)
abstract class IntegrationTestSupport {
    static final int TTL = 180;
    private final String prefix = "it:" + UUID.randomUUID() + ':';
    private final List<String> keys = new ArrayList<>();

    @BeforeAll
    static void clusterReady() throws Exception { IntegrationEnvironment.awaitReady(); }

    String key(String suffix) {
        String key = prefix + suffix;
        keys.add(key);
        return key;
    }

    CanCacheClient agentClient() throws Exception { return IntegrationEnvironment.connect(IntegrationEnvironment.agent()); }

    static void assertValue(CanCacheClient client, String key, String expected) throws Exception {
        assertEquals(expected, client.getValue(key).orElseThrow(() -> new AssertionError("Missing " + key)).asString());
    }

    @AfterEach
    void deleteOwnedKeys() throws Exception {
        if (keys.isEmpty()) return;
        try (CanCacheClient client = agentClient()) {
            for (String key : keys) client.delete(key);
        }
    }
}
