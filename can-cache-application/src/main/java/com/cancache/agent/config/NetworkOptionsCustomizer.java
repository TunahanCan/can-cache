package com.cancache.agent.config;

import io.quarkus.vertx.VertxOptionsCustomizer;
import io.vertx.core.VertxOptions;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;

/** Apply application sizing to the Vert.x instance whose lifecycle Quarkus manages. */
@Singleton
public class NetworkOptionsCustomizer implements VertxOptionsCustomizer {
    private final AppProperties properties;

    @Inject
    public NetworkOptionsCustomizer(AppProperties properties) {
        this.properties = properties;
    }

    @Override
    public void accept(VertxOptions options) {
        int threads = properties.network().eventLoopThreads();
        if (threads > 0) {
            options.setEventLoopPoolSize(threads);
        }
        // A non-positive value retains Quarkus's CPU/memory-aware default.
        // Worker executors are sized separately: Quarkus owns the shared executor.
    }
}
