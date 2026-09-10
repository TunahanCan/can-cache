package com.cancache.agent.cluster;

import com.cancache.agent.core.CacheEngine;
import com.cancache.agent.core.StoredValueCodec;
import com.cancache.agent.metric.Counter;
import com.cancache.agent.metric.MetricsRegistry;
import org.jboss.logging.Logger;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

public final class AntiEntropyRepairer
{
    private static final Logger LOG = Logger.getLogger(AntiEntropyRepairer.class);

    private final ConsistentHashRing<Node<String, String>> ring;
    private final Node<String, String> localNode;
    private final CacheEngine<String, String> localEngine;
    private final int replicationFactor;
    private final int maxRepairsPerRun;
    private final int repairRatePerSecond;
    // Keep only unfinished key/replica positions across runs, never cached values or TTLs.
    private final Map<String, Integer> pendingEntries = new HashMap<>();
    private final AtomicLong nextRepairNanos = new AtomicLong();
    private final LongSupplier nanoTime;
    private final Counter runs;
    private final Counter repairs;
    private final Counter conflicts;
    private final Counter failures;

    public AntiEntropyRepairer(ConsistentHashRing<Node<String, String>> ring,
                               Node<String, String> localNode,
                               CacheEngine<String, String> localEngine,
                               int replicationFactor,
                               MetricsRegistry metrics)
    {
        this(ring, localNode, localEngine, replicationFactor, metrics, 1_000, 100);
    }

    public AntiEntropyRepairer(ConsistentHashRing<Node<String, String>> ring,
                               Node<String, String> localNode,
                               CacheEngine<String, String> localEngine,
                               int replicationFactor,
                               MetricsRegistry metrics,
                               int maxRepairsPerRun,
                               int repairRatePerSecond)
    {
        this(ring, localNode, localEngine, replicationFactor, metrics,
                maxRepairsPerRun, repairRatePerSecond, System::nanoTime);
    }

    AntiEntropyRepairer(ConsistentHashRing<Node<String, String>> ring,
                        Node<String, String> localNode,
                        CacheEngine<String, String> localEngine,
                        int replicationFactor,
                        MetricsRegistry metrics,
                        int maxRepairsPerRun,
                        int repairRatePerSecond,
                        LongSupplier nanoTime)
    {
        this.ring = Objects.requireNonNull(ring, "ring");
        this.localNode = Objects.requireNonNull(localNode, "localNode");
        this.localEngine = Objects.requireNonNull(localEngine, "localEngine");
        this.replicationFactor = Math.max(1, replicationFactor);
        this.maxRepairsPerRun = Math.max(1, maxRepairsPerRun);
        this.repairRatePerSecond = Math.max(0, repairRatePerSecond);
        this.nanoTime = Objects.requireNonNull(nanoTime, "nanoTime");
        this.runs = counter(metrics, "anti_entropy_runs_total");
        this.repairs = counter(metrics, "anti_entropy_repairs_total");
        this.conflicts = counter(metrics, "anti_entropy_conflicts_total");
        this.failures = counter(metrics, "anti_entropy_failures_total");
    }

    public synchronized void runOnce()
    {
        increment(runs);
        Set<String> liveKeys = new HashSet<>();
        localEngine.forEachEntry((key, valueBytes, engineExpireAt) -> liveKeys.add(key));
        pendingEntries.keySet().retainAll(liveKeys);
        if (pendingEntries.isEmpty()) {
            liveKeys.forEach(key -> pendingEntries.put(key, 0));
        }

        AtomicInteger repairBudget = new AtomicInteger(maxRepairsPerRun);
        localEngine.forEachEntry((key, valueBytes, engineExpireAt) ->
                repairEntry(key, new String(valueBytes, StandardCharsets.UTF_8), engineExpireAt, repairBudget));
    }

    private void repairEntry(String key, String value, long engineExpireAt, AtomicInteger repairBudget)
    {
        Integer nextReplica = pendingEntries.get(key);
        if (repairBudget.get() <= 0 || nextReplica == null) {
            return;
        }
        Duration ttl = ttlForRepair(value, engineExpireAt, System.currentTimeMillis());
        if (Duration.ZERO.equals(ttl)) {
            pendingEntries.remove(key);
            return;
        }

        List<Node<String, String>> replicas = ring.getReplicas(key.getBytes(StandardCharsets.UTF_8), replicationFactor);
        if (replicas.stream().noneMatch(node -> Objects.equals(node.id(), localNode.id()))) {
            pendingEntries.remove(key);
            return;
        }
        List<Node<String, String>> remoteReplicas = replicas.stream()
                .filter(node -> !Objects.equals(node.id(), localNode.id()))
                .toList();
        if (nextReplica >= remoteReplicas.size()) {
            pendingEntries.remove(key);
            return;
        }
        if (!tryAcquireRepairSlot()) {
            return;
        }
        for (int index = nextReplica; index < remoteReplicas.size(); index++) {
            if (repairBudget.get() <= 0) {
                pendingEntries.put(key, index);
                return;
            }
            repairReplica(key, value, ttl, remoteReplicas.get(index));
            repairBudget.decrementAndGet();
        }
        pendingEntries.remove(key);
    }

    private boolean tryAcquireRepairSlot()
    {
        if (repairRatePerSecond <= 0) {
            return true;
        }
        long now = nanoTime.getAsLong();
        long interval = TimeUnit.SECONDS.toNanos(1) / repairRatePerSecond;
        while (true) {
            long next = nextRepairNanos.get();
            if (now < next) {
                return false;
            }
            long updated = now + interval;
            if (nextRepairNanos.compareAndSet(next, updated)) {
                return true;
            }
        }
    }

    private void repairReplica(String key, String value, Duration ttl, Node<String, String> replica)
    {
        try {
            String remoteValue = replica.get(key);
            ReplicaRecord source = ReplicaRecord.decode(value);
            ReplicaRecord remote = ReplicaRecord.decode(remoteValue);
            if (source != null) {
                if (remote == null || source.compareVersion(remote) > 0) {
                    if (replica.apply(key, value, null)) increment(repairs);
                }
                return;
            }
            if (remoteValue == null || encodedValueExpired(remoteValue, System.currentTimeMillis())) {
                if (replica.compareAndSet(key, remoteValue, value, ttl)) {
                    increment(repairs);
                } else {
                    increment(failures);
                }
                return;
            }
            if (!Objects.equals(remoteValue, value)) {
                increment(conflicts);
            }
        } catch (RuntimeException e) {
            increment(failures);
            LOG.debugf(e, "Anti-entropy repair failed for key %s on node %s", key, replica.id());
        }
    }

    private static Duration ttlForRepair(String encodedValue, long engineExpireAt, long now)
    {
        if (ReplicaRecord.decode(encodedValue) != null) return null;
        StoredValueCodec.StoredValue storedValue = StoredValueCodec.decode(encodedValue);
        if (storedValue.hasMetadata()) {
            return ttlFromExpireAt(storedValue.expireAt(), now);
        }
        return ttlFromExpireAt(engineExpireAt, now);
    }

    private static boolean encodedValueExpired(String encodedValue, long now)
    {
        if (ReplicaRecord.decode(encodedValue) != null) return false;
        StoredValueCodec.StoredValue storedValue = StoredValueCodec.decode(encodedValue);
        return storedValue.hasMetadata() && storedValue.expired(now);
    }

    private static Duration ttlFromExpireAt(long expireAt, long now)
    {
        if (expireAt <= 0L || expireAt == Long.MAX_VALUE) {
            return null;
        }
        long remaining = expireAt - now;
        return remaining <= 0L ? Duration.ZERO : Duration.ofMillis(remaining);
    }

    private static Counter counter(MetricsRegistry metrics, String name)
    {
        return metrics == null ? null : metrics.counter(name);
    }

    private static void increment(Counter counter)
    {
        if (counter != null) {
            counter.inc();
        }
    }
}
