package com.cancache.agent.service;

import com.cancache.agent.model.NodeStats;
import com.cancache.agent.model.InstanceMetadata;
import com.cancache.agent.model.UpstreamState;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class UpstreamRegistryTest {

    @Test
    void shouldKeepRegisteredNodesSeparateByPort() {
        UpstreamRegistry registry = new UpstreamRegistry();

        NodeStats first = registry.register("127.0.0.1", 11212, 5_000);
        NodeStats second = registry.register("127.0.0.1", 11213, 5_000);

        assertEquals(2, registry.total());
        assertEquals(List.of("127.0.0.1:11212", "127.0.0.1:11213"),
                registry.all().stream().map(NodeStats::address).toList());
        assertSame(first, registry.register("127.0.0.1", 11212, 5_000));
        assertSame(second, registry.register("127.0.0.1", 11213, 5_000));
    }

    @Test
    void shouldBoundUniqueRegistrationsWhileAllowingLeaseRenewal() {
        UpstreamRegistry registry = new UpstreamRegistry();

        NodeStats first = registry.register("127.0.0.1", 11212, 5_000, 2);
        registry.register("127.0.0.1", 11213, 5_000, 2);

        assertSame(first, registry.register("127.0.0.1", 11212, 5_000, 2));
        assertThrows(UpstreamRegistry.RegistrationCapacityExceededException.class,
                () -> registry.register("127.0.0.1", 11214, 5_000, 2));
        assertEquals(2, registry.total());
    }

    @Test
    void shouldExposeOnlyHealthyNodesAsReady() {
        UpstreamRegistry registry = new UpstreamRegistry();
        NodeStats first = registry.register("127.0.0.1", 11212, 5_000);
        NodeStats second = registry.register("127.0.0.1", 11213, 5_000);

        first.state(UpstreamState.UP);
        second.state(UpstreamState.DOWN);

        assertEquals(List.of("127.0.0.1:11212"),
                registry.ready().stream().map(NodeStats::address).toList());
    }

    @Test
    void shouldRemoveExpiredRegistrations() {
        AtomicLong clock = new AtomicLong();
        UpstreamRegistry registry = new UpstreamRegistry(clock::get);
        registry.register("127.0.0.1", 11212, 1);

        clock.set(1_001);
        registry.cleanupExpiredRegistrations();

        assertEquals(0, registry.total());
    }

    @Test
    void expiredLeaseShouldStopRoutingAtItsDeadlineBeforeTheCleanupTimerRuns() {
        AtomicLong clock = new AtomicLong();
        UpstreamRegistry registry = new UpstreamRegistry(clock::get);
        NodeStats node = registry.register("cache-node", 11212, 1_000);
        node.state(UpstreamState.UP);

        clock.set(999);
        assertEquals(List.of(node), registry.ready());
        assertEquals(1, registry.upCount());

        clock.set(1_000);
        assertTrue(registry.ready().isEmpty());
        assertEquals(0, registry.upCount());
        assertTrue(registry.managed().isEmpty());
        assertFalse(registry.isManaged(node));
        assertFalse(registry.isManagedAddress(node.address()));
        assertFalse(registry.transitionIfManaged(node, UpstreamState.UP, UpstreamState.DOWN));
    }

    @Test
    void expiredLeaseShouldNotDisableAHealthyDnsDiscoveredNode() {
        AtomicLong clock = new AtomicLong();
        UpstreamRegistry registry = new UpstreamRegistry(clock::get);
        registry.replace(List.of("cache-node"), 11212);
        NodeStats node = registry.register("cache-node", 11212, 1_000);
        node.state(UpstreamState.UP);

        clock.set(1_000);

        assertEquals(List.of(node), registry.ready());
        assertTrue(registry.isManaged(node));
        assertEquals(1, registry.upCount());
    }

    @Test
    void expiredLeasesShouldFreeCapacityBeforeTheCleanupTimerRuns() {
        AtomicLong clock = new AtomicLong();
        UpstreamRegistry registry = new UpstreamRegistry(clock::get);
        NodeStats expired = registry.register("cache-old", 11212, 1_000, 1);
        expired.state(UpstreamState.UP);
        expired.incActiveConn();

        clock.set(1_000);
        NodeStats replacement = registry.register("cache-new", 11212, 1_000, 1);

        assertEquals(2, registry.total(), "The active orphan retains its existing connection counters");
        assertFalse(registry.isManaged(expired));
        assertTrue(registry.isManaged(replacement));
        assertEquals(UpstreamState.DOWN, expired.state());
        assertThrows(UpstreamRegistry.RegistrationCapacityExceededException.class,
                () -> registry.register("cache-third", 11212, 1_000, 1));
    }

    @Test
    void expiredRegistrationShouldClearAdvertisedMetadataWhilePreservingDnsDiscovery() {
        AtomicLong clock = new AtomicLong(1_700_000_000_000L);
        UpstreamRegistry registry = new UpstreamRegistry(clock::get);
        registry.replace(List.of("cache-node"), 11212);
        InstanceMetadata metadata = new InstanceMetadata("node-1", 8081, "replication-node", 18081);
        NodeStats node = registry.register("cache-node", 11212, 1000, 10, metadata);
        node.state(UpstreamState.UP);
        var registeredAt = node.registeredAt();
        var expiresAt = node.registrationExpiresAt();

        clock.addAndGet(999);
        registry.cleanupExpiredRegistrations();
        assertEquals(metadata, node.metadata());
        clock.incrementAndGet();
        registry.cleanupExpiredRegistrations();

        assertSame(node, registry.all().getFirst());
        assertEquals(1, registry.total());
        assertTrue(registry.isManaged(node));
        assertEquals(List.of(node), registry.ready());
        assertNull(node.metadata(), "Expired registration must not advertise potentially stale endpoints");
        assertEquals(registeredAt, node.lastRegistration());
        assertEquals(expiresAt, node.registrationExpiresAt());

        InstanceMetadata refreshed = new InstanceMetadata("node-2", 9091, "replication-node", 19081);
        assertSame(node, registry.register("cache-node", 11212, 1000, 10, refreshed));
        assertEquals(refreshed, node.metadata());
        assertEquals(registeredAt.plusSeconds(1), node.lastRegistration());
    }

    @Test
    void shouldRetainActiveOrphanWithoutRoutingNewConnections() {
        AtomicLong clock = new AtomicLong();
        UpstreamRegistry registry = new UpstreamRegistry(clock::get);
        NodeStats node = registry.register("127.0.0.1", 11212, 1);
        node.state(UpstreamState.UP);
        node.incActiveConn();

        clock.set(1_001);
        registry.cleanupExpiredRegistrations();

        assertEquals(1, registry.total());
        assertEquals(UpstreamState.DOWN, node.state());
        assertTrue(registry.ready().isEmpty());
        assertFalse(registry.isManaged(node));

        node.decActiveConn();
        registry.cleanupExpiredRegistrations();

        assertEquals(0, registry.total());
    }

    @Test
    void registrationRenewalAndCleanupShouldBeAtomic() throws Exception {
        AtomicLong clock = new AtomicLong();
        UpstreamRegistry registry = new UpstreamRegistry(clock::get);
        registry.register("127.0.0.1", 11212, 1);

        int iterations = 250;
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            for (int i = 0; i < iterations; i++) {
                clock.addAndGet(5_001);
                CountDownLatch start = new CountDownLatch(1);
                var cleanup = executor.submit(() -> {
                    await(start);
                    registry.cleanupExpiredRegistrations();
                });
                var renewal = executor.submit(() -> {
                    await(start);
                    registry.register("127.0.0.1", 11212, 5_000);
                });

                start.countDown();
                cleanup.get(2, TimeUnit.SECONDS);
                renewal.get(2, TimeUnit.SECONDS);

                assertEquals(1, registry.total());
                assertTrue(registry.isManaged(registry.all().getFirst()));
            }
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(2, TimeUnit.SECONDS));
        }
    }

    @Test
    void invalidDiscoverySnapshotShouldNotBePartiallyApplied() {
        UpstreamRegistry registry = new UpstreamRegistry();

        assertThrows(IllegalArgumentException.class,
                () -> registry.replace(List.of("127.0.0.1", "not a valid host"), 11212));

        assertEquals(0, registry.total());
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(2, TimeUnit.SECONDS));
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new AssertionError(interrupted);
        }
    }
}
