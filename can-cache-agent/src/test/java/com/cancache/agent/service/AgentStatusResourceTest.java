package com.cancache.agent.service;

import com.cancache.agent.config.AgentConfig;
import com.cancache.agent.model.InstanceMetadata;
import com.cancache.agent.model.UpstreamState;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.quarkus.value.registry.ValueRegistry;
import io.quarkus.runtime.configuration.DurationConverter;
import io.quarkus.vertx.http.HttpServer;
import io.smallrye.config.SmallRyeConfigBuilder;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.time.Instant;
import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class AgentStatusResourceTest {
    @Test
    void statusShouldExposeRuntimeAndAdvertisedPortsWithoutGuessingMissingMetadataOrLeakingSecrets() throws Exception {
        AgentStatusResource resource = resource(21111, 21311, 28080);
        resource.registry.replace(List.of("dns-node"), 11213);
        var node = resource.registry.register("registered-node", 11212, 15000, 10,
                new InstanceMetadata("local-node-1", 28081, "replication-node", 29081));
        node.state(UpstreamState.UP);
        node.incActiveConn();
        node.addBytesIn(100);
        node.addBytesOut(250);

        var status = resource.status();
        assertEquals(2, status.totalInstances());
        assertEquals(1, status.healthyInstances());
        assertEquals(21111, status.agent().proxyPort());
        assertEquals(21311, status.agent().registrationPort());
        assertEquals(28080, status.agent().httpPort());
        assertEquals("RR", status.agent().selectionPolicy());

        var advertised = status.instances().stream().filter(instance -> "registered-node".equals(instance.host()))
                .findFirst().orElseThrow();
        assertEquals("local-node-1", advertised.nodeId());
        assertEquals(11212, advertised.cachePort());
        assertEquals(28081, advertised.httpPort());
        assertEquals("replication-node", advertised.replicationHost());
        assertEquals(29081, advertised.replicationPort());
        assertEquals(Instant.ofEpochMilli(1_700_000_000_000L), advertised.registeredAt());
        assertEquals(advertised.registeredAt().plusSeconds(15), advertised.registrationExpiresAt());
        assertEquals(1, advertised.activeConnections());
        assertEquals(100, advertised.bytesIn());
        assertEquals(250, advertised.bytesOut());

        var discovered = status.instances().stream().filter(instance -> "dns-node".equals(instance.host()))
                .findFirst().orElseThrow();
        assertEquals(11213, discovered.cachePort());
        assertNull(discovered.nodeId());
        assertNull(discovered.httpPort());
        assertNull(discovered.replicationHost());
        assertNull(discovered.replicationPort());
        assertNull(discovered.registeredAt());
        assertNull(discovered.lastRegistration());
        assertNull(discovered.registrationExpiresAt());

        String json = new ObjectMapper().findAndRegisterModules().writeValueAsString(status);
        assertFalse(json.contains("status-must-not-expose-this-token"));
        assertFalse(json.contains("registrationToken"));
    }

    @Test
    void statusShouldReportUnavailableListenersAsUnknownRatherThanConfiguredPorts() {
        AgentStatusResource resource = resource(-1, -1, 0);
        var status = resource.status();
        assertNull(status.agent().proxyPort());
        assertNull(status.agent().registrationPort());
        assertNull(status.agent().httpPort());
    }

    private static AgentStatusResource resource(int proxyPort, int registrationPort, int httpPort) {
        AgentStatusResource resource = new AgentStatusResource();
        resource.registry = new UpstreamRegistry(() -> 1_700_000_000_000L);
        resource.metrics = new MetricsModel();
        resource.tracker = new ConnectionTracker();
        resource.proxyServer = new TcpProxyServer() {
            @Override
            int actualPort() {
                return proxyPort;
            }
        };
        resource.registrationService = new RegistrationService() {
            @Override
            int actualPort() {
                return registrationPort;
            }
        };
        resource.config = new SmallRyeConfigBuilder()
                .withMapping(AgentConfig.class)
                .withConverter(Duration.class, 100, new DurationConverter())
                .withDefaultValue("agent.discovery.dns", "cache.internal")
                .withDefaultValue("agent.registration.token", "status-must-not-expose-this-token")
                .build().getConfigMapping(AgentConfig.class);
        resource.runtimeValues = (ValueRegistry) Proxy.newProxyInstance(ValueRegistry.class.getClassLoader(),
                new Class<?>[]{ValueRegistry.class}, (proxy, method, args) -> {
                    assertEquals("getOrDefault", method.getName());
                    assertEquals(HttpServer.HTTP_PORT, args[0]);
                    return httpPort;
                });
        return resource;
    }
}
