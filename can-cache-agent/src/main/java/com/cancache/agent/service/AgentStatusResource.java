package com.cancache.agent.service;

import com.cancache.agent.config.AgentConfig;
import com.cancache.agent.model.ConnectionRecord;
import com.cancache.agent.model.InstanceMetadata;
import com.cancache.agent.model.NodeStats;
import io.quarkus.value.registry.ValueRegistry;
import io.quarkus.vertx.http.HttpServer;
import jakarta.inject.Inject;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.MediaType;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

@Path("/agent")
@Produces(MediaType.APPLICATION_JSON)
public class AgentStatusResource {

    @Inject
    UpstreamRegistry registry;

    @Inject
    MetricsModel metrics;

    @Inject
    ConnectionTracker tracker;

    @Inject
    TcpProxyServer proxyServer;

    @Inject
    RegistrationService registrationService;

    @Inject
    AgentConfig config;

    @Inject
    ValueRegistry runtimeValues;

    @GET
    @Path("/instances")
    public AgentStatusResponse status() {
        List<InstanceStatus> instances = registry.all().stream()
                .map(this::toInstance)
                .toList();

        List<ConnectionSummary> recentConnections = tracker.latest().stream()
                .map(this::toConnection)
                .toList();

        return new AgentStatusResponse(
                Instant.now(),
                metrics.startedAt(),
                Duration.between(metrics.startedAt(), Instant.now()).toSeconds(),
                registry.total(),
                registry.upCount(),
                metrics.activeConnections(),
                metrics.bytesIn(),
                metrics.bytesOut(),
                metrics.dnsChanges(),
                metrics.latestEvents(),
                instances,
                recentConnections,
                proxyServer.lifecycleState(),
                proxyServer.isListening(),
                proxyServer.isAccepting(),
                proxyServer.pendingConnections(),
                metrics.totalConnections(),
                metrics.rejectedConnections(),
                metrics.dialFailures(),
                metrics.failovers(),
                metrics.idleTimeouts(),
                registrationService.isListening(),
                new AgentDetails(
                        config.listen().host(),
                        positivePort(proxyServer.actualPort()),
                        config.registration().host(),
                        positivePort(registrationService.actualPort()),
                        positivePort(runtimeValues.getOrDefault(HttpServer.HTTP_PORT, 0)),
                        config.selection().policy().name(),
                        config.listen().maxConnections(),
                        config.listen().maxPendingConnections(),
                        config.timeouts().connect().toMillis(),
                        config.timeouts().idle().toMillis(),
                        config.health().interval().toMillis(),
                        config.discovery().enabled(),
                        config.discovery().dns(),
                        config.registration().enabled())
        );
    }

    private InstanceStatus toInstance(NodeStats node) {
        InstanceMetadata metadata = node.metadata();
        return new InstanceStatus(
                node.address(),
                node.state().name(),
                node.activeConn(),
                node.pendingConn(),
                node.totalConn(),
                node.bytesIn(),
                node.bytesOut(),
                node.errorCount(),
                node.lastCheck(),
                node.lastCheckAge().toSeconds(),
                node.lastError(),
                metadata == null ? null : metadata.nodeId(),
                node.upstreamAddress().host(),
                node.upstreamAddress().port(),
                metadata == null ? null : metadata.httpPort(),
                metadata == null ? null : metadata.replicationHost(),
                metadata == null ? null : metadata.replicationPort(),
                node.registeredAt(),
                node.lastRegistration(),
                node.registrationExpiresAt()
        );
    }

    private ConnectionSummary toConnection(ConnectionRecord record) {
        return new ConnectionSummary(
                record.client(),
                record.upstream(),
                record.start(),
                record.end(),
                record.duration().toMillis(),
                record.bytesIn(),
                record.bytesOut()
        );
    }

    public record AgentStatusResponse(
            Instant now,
            Instant startedAt,
            long uptimeSeconds,
            int totalInstances,
            int healthyInstances,
            int activeConnections,
            long bytesIn,
            long bytesOut,
            long dnsChanges,
            List<String> latestEvents,
            List<InstanceStatus> instances,
            List<ConnectionSummary> recentConnections,
            String state,
            boolean listening,
            boolean accepting,
            int pendingConnections,
            long totalConnections,
            long rejectedConnections,
            long dialFailures,
            long failovers,
            long idleTimeouts,
            boolean registrationListening,
            AgentDetails agent
    ) {
    }

    public record InstanceStatus(
            String address,
            String state,
            int activeConnections,
            int pendingConnections,
            long totalConnections,
            long bytesIn,
            long bytesOut,
            long errorCount,
            Instant lastCheck,
            long lastCheckAgeSeconds,
            String lastError,
            String nodeId,
            String host,
            int cachePort,
            Integer httpPort,
            String replicationHost,
            Integer replicationPort,
            Instant registeredAt,
            Instant lastRegistration,
            Instant registrationExpiresAt
    ) {
    }

    static Integer positivePort(int port) {
        return port > 0 && port <= 65535 ? port : null;
    }

    public record AgentDetails(
            String host,
            Integer proxyPort,
            String registrationHost,
            Integer registrationPort,
            Integer httpPort,
            String selectionPolicy,
            int maxConnections,
            int maxPendingConnections,
            long connectTimeoutMillis,
            long idleTimeoutMillis,
            long healthIntervalMillis,
            boolean discoveryEnabled,
            String discoveryDns,
            boolean registrationEnabled
    ) {
    }

    public record ConnectionSummary(
            String client,
            String upstream,
            Instant start,
            Instant end,
            long durationMs,
            long bytesIn,
            long bytesOut
    ) {
    }
}
