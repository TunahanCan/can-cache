package com.cancache.agent.integration;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.*;

class MetricsEndpointIntegrationTest extends IntegrationTestSupport {
    @Test
    void everyNodeExposesCacheAndReplicationMetrics() throws Exception {
        for (var node : IntegrationEnvironment.nodes()) {
            try (CanCacheClient client = IntegrationEnvironment.connect(node.cache())) {
                String key = key("metric-init-" + node.cache().port());
                assertEquals("STORED", client.set(key, 0, TTL, "value"));
                assertValue(client, key, "value");
                assertTrue(client.getValue(key("metric-miss-" + node.cache().port())).isEmpty());
            }
            String metrics = IntegrationEnvironment.metrics(node);
            for (String marker : List.of("# TYPE cache_misses counter", "# TYPE cache_get_seconds summary",
                    "# TYPE cache_set_seconds summary", "node_id=\"", "role=\"", "hinted_handoff_failures_total{",
                    "cluster_epoch_increments_total{", "read_repair_attempts_total{", "anti_entropy_runs_total{")) {
                assertTrue(metrics.contains(marker), node.address() + " missing " + marker);
            }
        }
    }

    @Test
    void missesAndOperationTimersIncreaseAfterVerifiedProtocolTraffic() throws Exception {
        var node = IntegrationEnvironment.nodes().getFirst();
        String before = IntegrationEnvironment.metrics(node);
        // An absent key is looked up locally as well as remotely, so the local cache miss counter must advance.
        try (CanCacheClient client = IntegrationEnvironment.connect(node.cache())) {
            for (int i = 0; i < 4; i++) assertTrue(client.getValue(key("metric-delta-" + i)).isEmpty());
        }
        IntegrationEnvironment.await("Prometheus miss counter delta", () -> {
            String after = IntegrationEnvironment.metrics(node);
            assertTrue(sampleSum(after, "cache_misses_total") >= sampleSum(before, "cache_misses_total") + 4);
            assertTrue(sampleSum(after, "cache_get_seconds_count") >= sampleSum(before, "cache_get_seconds_count") + 4);
        });
    }

    static double sampleSum(String body, String metric) {
        Pattern pattern = Pattern.compile("(?m)^" + Pattern.quote(metric) + "(?:\\{[^\\r\\n]*})?\\s+([^\\s]+)");
        var matcher = pattern.matcher(body);
        double total = 0;
        boolean found = false;
        while (matcher.find()) { total += Double.parseDouble(matcher.group(1)); found = true; }
        assertTrue(found, "Missing Prometheus sample " + metric);
        assertTrue(Double.isFinite(total), "Invalid sample " + metric);
        return total;
    }
}
