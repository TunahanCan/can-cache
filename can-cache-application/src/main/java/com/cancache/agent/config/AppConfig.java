package com.cancache.agent.config;

import com.cancache.agent.cluster.ClusterClient;
import com.cancache.agent.cluster.ClusterState;
import com.cancache.agent.cluster.ConsistentHashRing;
import com.cancache.agent.cluster.FlushState;
import com.cancache.agent.cluster.HashFn;
import com.cancache.agent.cluster.HintedHandoffService;
import com.cancache.agent.cluster.Node;
import com.cancache.agent.cluster.QuorumPolicy;
import com.cancache.agent.cluster.ReplicaRecord;
import com.cancache.agent.cluster.coordination.CoordinationService;
import com.cancache.agent.codec.StringCodec;
import com.cancache.agent.core.CacheEngine;
import com.cancache.agent.core.EvictionPolicyType;
import com.cancache.agent.metric.MetricsRegistry;
import com.cancache.agent.pubsub.Broker;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.vertx.core.Vertx;
import io.vertx.core.WorkerExecutor;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.context.AutoClose;
import jakarta.enterprise.inject.Disposes;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import java.time.Duration;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * CDI tarafından yönetilen bu yapılandırma sınıfı, önbellek motoru, metrik
 * bileşenleri ve küme istemcisi gibi uygulamanın
 * çalışması için gerekli tüm tekil bean'leri üretir. Bean oluşturulurken
 * {@link AppProperties} üzerinden okunan değerler kullanılır ve yaşam döngüsü
 * boyunca gerekli kaynakların başlatılıp kapatılmasından sorumludur.
 */

@ApplicationScoped
public class AppConfig {

    private final AppProperties properties;

    @Inject
    public AppConfig(AppProperties properties) {
        this.properties = properties;
    }

    @Produces
    @Singleton
    public WorkerExecutor workerExecutor(Vertx vertx)
    {
        int poolSize = Math.max(1, properties.network().workerThreads());
        return vertx.createSharedWorkerExecutor("can-cache-worker", poolSize, 1, TimeUnit.MINUTES);
    }

    void disposeWorkerExecutor(@Disposes WorkerExecutor workerExecutor)
    {
        workerExecutor.close().toCompletionStage().toCompletableFuture().join();
    }


    @Produces
    @Singleton
    @AutoClose
    public CacheEngine<String, String> cacheEngine(
            MetricsRegistry metrics,
            Broker broker,
            Vertx vertx,
            MeterRegistry meterRegistry)
    {
        var cacheProps = properties.cache();
        CacheEngine<String, String> engine = CacheEngine.builder(StringCodec.UTF8, StringCodec.UTF8)
        .segments(cacheProps.segments())
        .maxCapacity(cacheProps.maxCapacity())
        .cleanerPollMillis(cacheProps.cleanerPollMillis())
        .evictionPolicy(EvictionPolicyType.fromConfig(cacheProps.evictionPolicy()))
        .metrics(metrics)
        .broker(broker)
        .vertx(vertx)
        .build();
        Gauge.builder("cache_expiration_entries", engine, CacheEngine::expirationEntryCount).register(meterRegistry);
        return engine;
    }

    @Produces
    @Singleton
    public ConsistentHashRing<Node<String, String>> ring()
    {
        HashFn hash = Arrays::hashCode;
        return new ConsistentHashRing<>(hash, properties.cluster().virtualNodes());
    }

    @Produces
    @Singleton
    public Node<String, String> localNode(CacheEngine<String, String> engine)
    {
        var discovery = properties.cluster().discovery();
        var replication = properties.cluster().replication();

        final String resolvedId = discovery.nodeId()
                .filter(id -> !id.isBlank())
                .orElseGet(() -> {
                    String host = replication.advertiseHost();
                    if (host == null || host.isBlank() || "0.0.0.0".equals(host)) {
                        host = replication.bindHost();
                    }
                    if (host == null || host.isBlank() || "0.0.0.0".equals(host)) {
                        host = "127.0.0.1";
                    }
                    return host + ":" + replication.port();
                });
        return new Node<>()
        {
            @Override
            public boolean set(String k, String v, Duration ttl) {
                return engine.set(k, v, ttl);
            }

            @Override
            public String get(String k) {
                return engine.get(k);
            }

            @Override
            public boolean apply(String k, String v, Duration ttl) {
                return engine.setIf(k, v, ttl, current -> ReplicaRecord.mayApply(current, v));
            }

            @Override
            public boolean compareAndSet(String k, String expected, String v, Duration ttl) {
                return engine.setIf(k, v, ttl, current -> java.util.Objects.equals(current, expected));
            }

            @Override
            public boolean delete(String k) {
                return engine.delete(k);
            }

            @Override
            public boolean replayLegacyDelete(String k) {
                return engine.deleteLegacy(k);
            }

            @Override
            public boolean compareAndSwap(String k, String v, long expectedCas, Duration ttl) {
                return engine.compareAndSwap(k, v, expectedCas, ttl);
            }

            @Override
            public void clear() {
                engine.clear();
            }

            @Override
            public void installFlush(FlushState.Snapshot snapshot) {
                engine.flushState().merge(snapshot);
            }

            @Override
            public String id() {
                return resolvedId;
            }
        };
    }

    @Produces
    @Singleton
    public ClusterState clusterState(Node<String, String> localNode, MetricsRegistry metrics)
    {
        return new ClusterState(localNode.id(), metrics);
    }

    @Produces
    @Singleton
    public HintedHandoffService hintedHandoffService(MetricsRegistry metrics, MeterRegistry meterRegistry,
                                                    CacheEngine<String, String> engine)
    {
        var limits = properties.cluster().hintedHandoff();
        return new HintedHandoffService(metrics, new HintedHandoffService.Settings(
                limits.maxHintsPerNode(), limits.maxHints(), limits.maxBytesPerNode(), limits.maxBytes(),
                limits.maxNodes(), limits.maxAge()), meterRegistry, engine.flushState());
    }

    @Produces
    @Singleton
    @AutoClose
    public ClusterClient clusterClient(
            ConsistentHashRing<Node<String, String>> ring,
            CoordinationService coordinationService,
            HintedHandoffService hintedHandoffService,
            MetricsRegistry metrics,
            Node<String, String> localNode
    ) {
        var readRepair = properties.cluster().readRepair();
        var cluster = properties.cluster();
        return new ClusterClient(ring, cluster.replicationFactor(), StringCodec.UTF8,
                hintedHandoffService, metrics, new ClusterClient.ReadRepairSettings(
                readRepair.enabled(), readRepair.mode(), readRepair.async(), readRepair.quorumPolicy(),
                readRepair.maxThreads(), readRepair.queueCapacity(), readRepair.rateLimitPerSecond()),
                strictPlacement(cluster, localNode));
    }

    public static ConsistentHashRing<String> strictPlacement(AppProperties.Cluster cluster, Node<String, String> localNode) {
        if (cluster.readRepair().quorumPolicy() != QuorumPolicy.STRICT) return null;
        List<String> members = cluster.strictMembers().orElseGet(() ->
                cluster.replicationFactor() == 1 ? List.of(localNode.id()) : List.of());
        if (members.size() < Math.max(1, cluster.replicationFactor())
                || !members.contains(localNode.id()) || new HashSet<>(members).size() != members.size()
                || members.stream().anyMatch(String::isBlank)) {
            throw new IllegalArgumentException("STRICT requires app.cluster.strict-members with unique node IDs, "
                    + "including the local node and at least replication-factor members");
        }
        ConsistentHashRing<String> placement = new ConsistentHashRing<>(Arrays::hashCode, cluster.virtualNodes());
        for (String id : members) placement.addNode(id, id.getBytes(StandardCharsets.UTF_8));
        return placement;
    }

}
