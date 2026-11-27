package com.cancache.agent;

import com.cancache.agent.cluster.ClusterClient;
import com.cancache.agent.config.AppProperties;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.Future;
import io.vertx.core.VerticleBase;
import io.vertx.core.Vertx;
import io.quarkus.test.junit.QuarkusTest;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertEquals;

@QuarkusTest
class CanCacheApplicationTests {

    @Inject
    ClusterClient cluster;

    @Inject
    Vertx vertx;

    @Inject
    AppProperties properties;

    @Test
    void applicationEventLoopSizingMustReachTheManagedVertxInstance() throws Exception {
        int threads = properties.network().eventLoopThreads();
        Set<Thread> eventLoops = ConcurrentHashMap.newKeySet();
        String deployment = vertx.deployVerticle(() -> new VerticleBase() {
            @Override
            public Future<?> start() {
                eventLoops.add(Thread.currentThread());
                return Future.succeededFuture();
            }
        }, new DeploymentOptions().setInstances(threads * 2))
                .toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
        try {
            assertEquals(threads, eventLoops.size());
        } finally {
            vertx.undeploy(deployment).toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
        }
    }

    @Nested
    class ContainerWiring {

        /**
         * Verifies that the Quarkus DI container successfully provides the ClusterClient bean.
         * This ensures basic inter-module integration is functioning upon application startup.
         */
        @Test
        void shouldInjectClusterClientSuccessfully() {
            // Given / When
            // (Injection handled by Quarkus)

            // Then
            assertNotNull(cluster, "ClusterClient bean should be injected by the container");
        }
    }
}
