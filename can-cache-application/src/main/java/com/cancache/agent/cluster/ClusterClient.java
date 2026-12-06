package com.cancache.agent.cluster;

import com.cancache.agent.codec.Codec;
import com.cancache.agent.cluster.handoff.HandoffRejectedException;
import com.cancache.agent.core.StoredValueCodec;
import com.cancache.agent.metric.Counter;
import com.cancache.agent.metric.MetricsRegistry;
import org.jboss.logging.Logger;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Tutarlı hash halkası üzerinden anahtarları ilgili düğümlere yönlendirerek
 * yazma/okuma işlemlerini gerçekleştiren istemci katmanıdır. Lider izleme
 * yaklaşımıyla ilk düğüm lider kabul edilir, çoğunluk onayı alındığında işlem
 * başarılı sayılır. Uzak düğümler geçici olarak ulaşılamadığında ipucu-handoff
 * mekanizması devreye girer.
 */
public final class ClusterClient implements AutoCloseable
{
    private static final Logger LOG = Logger.getLogger(ClusterClient.class);

    private final ConsistentHashRing<Node<String, String>> ring;
    private final int replicationFactor;
    private final Codec<String> keyCodec;
    private final HintedHandoffService hintedHandoffService;
    private final ReadRepairSettings readRepairSettings;
    private final FlushState flushState;
    private final ConsistentHashRing<String> fixedPlacement;
    private final ExecutorService repairExecutor;
    private final Set<String> repairsInFlight = java.util.concurrent.ConcurrentHashMap.newKeySet();
    private final AtomicLong nextRepairNanos = new AtomicLong();
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final Counter readRepairAttempts;
    private final Counter readRepairRepairs;
    private final Counter readRepairConflicts;

    public ClusterClient(ConsistentHashRing<Node<String, String>> ring,
                         int replicationFactor,
                         Codec<String> keyCodec,
                         HintedHandoffService hintedHandoffService)
    {
        this(ring, replicationFactor, keyCodec, hintedHandoffService, null, ReadRepairSettings.defaults());
    }

    public ClusterClient(ConsistentHashRing<Node<String, String>> ring,
                         int replicationFactor,
                         Codec<String> keyCodec,
                         HintedHandoffService hintedHandoffService,
                         MetricsRegistry metrics,
                         ReadRepairSettings readRepairSettings)
    {
        this(ring, replicationFactor, keyCodec, hintedHandoffService, metrics, readRepairSettings, null);
    }

    public ClusterClient(ConsistentHashRing<Node<String, String>> ring,
                         int replicationFactor,
                         Codec<String> keyCodec,
                         HintedHandoffService hintedHandoffService,
                         MetricsRegistry metrics,
                         ReadRepairSettings readRepairSettings,
                         ConsistentHashRing<String> fixedPlacement)
    {
        this.ring = Objects.requireNonNull(ring, "ring");
        this.replicationFactor = Math.max(1, replicationFactor);
        this.keyCodec = Objects.requireNonNull(keyCodec, "keyCodec");
        this.hintedHandoffService = Objects.requireNonNull(hintedHandoffService, "hintedHandoffService");
        this.readRepairSettings = readRepairSettings == null ? ReadRepairSettings.defaults() : readRepairSettings;
        this.flushState = hintedHandoffService.flushState();
        this.fixedPlacement = fixedPlacement;
        this.repairExecutor = boundedExecutor("read-repair-", this.readRepairSettings.maxThreads(),
                this.readRepairSettings.queueCapacity());
        this.readRepairAttempts = counter(metrics, "read_repair_attempts_total");
        this.readRepairRepairs = counter(metrics, "read_repair_repairs_total");
        this.readRepairConflicts = counter(metrics, "read_repair_conflicts_total");
    }

    public record ReadRepairSettings(boolean enabled, ReadRepairMode mode, boolean async,
                                     QuorumPolicy quorumPolicy, int maxThreads, int queueCapacity,
                                     int rateLimitPerSecond)
    {
        public ReadRepairSettings
        {
            mode = mode == null ? ReadRepairMode.FAST : mode;
            quorumPolicy = quorumPolicy == null ? QuorumPolicy.DEGRADED : quorumPolicy;
            maxThreads = Math.max(1, maxThreads);
            queueCapacity = Math.max(1, queueCapacity);
            rateLimitPerSecond = Math.max(0, rateLimitPerSecond);
        }

        public ReadRepairSettings(boolean enabled, ReadRepairMode mode, boolean async)
        {
            this(enabled, mode, async, QuorumPolicy.DEGRADED, 4, 1024, 500);
        }

        public static ReadRepairSettings defaults()
        {
            return new ReadRepairSettings(true, ReadRepairMode.FAST, true);
        }
    }

    private List<Node<String, String>> replicas(String key)
    {
        byte[] encodedKey = keyCodec.encode(key);
        if (fixedPlacement == null) return ring.getReplicas(encodedKey, replicationFactor);
        Map<String, Node<String, String>> available = new HashMap<>();
        ring.nodes().forEach(node -> available.put(node.id(), node));
        return fixedPlacement.getReplicas(encodedKey, replicationFactor).stream()
                .map(available::get).filter(Objects::nonNull).toList();
    }

    private int majority(int nodes)
    {
        return (nodes / 2) + 1;
    }

    private boolean strict() {
        return readRepairSettings.quorumPolicy() == QuorumPolicy.STRICT;
    }

    private int writeQuorum(int availableReplicas) {
        return majority(strict() ? replicationFactor : availableReplicas);
    }

    public boolean set(String key, String value, Duration ttl)
    {
        FlushState.Generation generation = flushState.active();
        List<Node<String, String>> nodes = replicas(key);
        if (nodes.size() < writeQuorum(nodes.size())) return false;
        List<ReplicaRead> reads = readAll(key, nodes);
        if (strict() && reachable(reads) < writeQuorum(nodes.size())) return false;
        String record = ReplicaRecord.create(value, ttl, newestRevision(reads), generation).encode();
        return replicate(key, record, nodes, null);
    }

    /** Admission is serialized at the key's primary, shared by all entry servers. */
    public boolean add(String key, String value, Duration ttl)
    {
        return conditionalWrite(key, value, ttl, null, true);
    }

    private boolean conditionalWrite(String key, String value, Duration ttl, Long expectedCas, boolean absent)
    {
        FlushState.Generation generation = flushState.active();
        List<Node<String, String>> nodes = replicas(key);
        if (nodes.size() < writeQuorum(nodes.size())) return false;
        Node<String, String> primary = nodes.getFirst();
        if (fixedPlacement != null && !primary.id().equals(
                fixedPlacement.getReplicas(keyCodec.encode(key), replicationFactor).getFirst())) {
            throw new IllegalStateException("Configured primary unavailable for conditional write");
        }
        List<ReplicaRead> reads = readAll(key, nodes);
        ReplicaRead primaryRead = reads.getFirst();
        if (!primaryRead.reachable()) throw new IllegalStateException("Primary unavailable for conditional write");
        if (strict() && reachable(reads) < writeQuorum(nodes.size())) return false;
        String newest = newestRecord(reads);
        if (absent && newest == null && reads.stream().anyMatch(read -> ReplicaRecord.liveValue(read.value()) != null)) {
            return false;
        }
        if (newest != null && !Objects.equals(newest, primaryRead.value())) {
            primary.apply(key, newest, null);
        }
        String current = primary.get(key);
        ReplicaRecord previous = ReplicaRecord.decode(current);
        if (newest != null && !Objects.equals(newest, current)
                && (previous == null || previous.compareVersion(ReplicaRecord.decode(newest)) < 0)) {
            return false;
        }
        String live = ReplicaRecord.liveValue(current);
        if (absent ? live != null : live == null || StoredValueCodec.decode(live).cas() != expectedCas) {
            return false;
        }
        String record = ReplicaRecord.create(value, ttl,
                Math.max(newestRevision(reads), previous == null ? 0 : previous.revision()), generation).encode();
        if (!primary.compareAndSet(key, current, record, null)) return false;
        return replicate(key, record, nodes, primary);
    }

    private boolean replicate(String key, String record, List<Node<String, String>> nodes,
                              Node<String, String> alreadyWritten)
    {
        int successes = 0;
        RuntimeException leaderFailure = null;
        HandoffRejectedException handoffFailure = null;
        for (int i = 0; i < nodes.size(); i++) {
            Node<String, String> node = nodes.get(i);
            if (node == alreadyWritten) { successes++; continue; }
            boolean applied = false;
            try {
                applied = node.apply(key, record, null);
            } catch (RuntimeException e) {
                if (i == 0) leaderFailure = e;
            }
            if (applied) {
                successes++;
            } else {
                // Admission failure is not a transport failure. Do not retry the
                // enqueue or acknowledge a write whose handoff cannot be retained.
                try {
                    hintedHandoffService.recordSet(node.id(), key, record, null);
                } catch (HandoffRejectedException e) {
                    if (handoffFailure == null) handoffFailure = e;
                    else handoffFailure.addSuppressed(e);
                }
            }
        }
        // Reachable replicas are still attempted; an error can therefore mean a
        // partial write, just as a quorum failure can. There is no rollback.
        if (handoffFailure != null) throw handoffFailure;
        if (successes >= writeQuorum(nodes.size())) return true;
        if (leaderFailure != null) throw leaderFailure;
        return false;
    }

    private List<ReplicaRead> readAll(String key, List<Node<String, String>> nodes) {
        List<ReplicaRead> reads = new ArrayList<>(nodes.size());
        for (Node<String, String> node : nodes) reads.add(readReplica(key, node));
        return reads;
    }

    private static long newestRevision(List<ReplicaRead> reads) {
        long revision = 0;
        for (ReplicaRead read : reads) {
            ReplicaRecord record = ReplicaRecord.decode(read.value());
            if (record != null) revision = Math.max(revision, record.revision());
        }
        return revision;
    }

    private static long reachable(List<ReplicaRead> reads) {
        return reads.stream().filter(ReplicaRead::reachable).count();
    }

    private static String newestRecord(List<ReplicaRead> reads) {
        ReplicaRecord winner = null;
        String encoded = null;
        for (ReplicaRead read : reads) {
            ReplicaRecord record = ReplicaRecord.decode(read.value());
            if (record != null && (winner == null || record.compareVersion(winner) > 0)) {
                winner = record;
                encoded = read.value();
            }
        }
        return encoded;
    }

    public String get(String key)
    {
        List<Node<String, String>> nodes = replicas(key);
        List<ReplicaRead> reads = readAll(key, nodes);
        if (strict() && reachable(reads) < majority(replicationFactor)) {
            if (reads.stream().anyMatch(read -> read.value() != null)) increment(readRepairConflicts);
            return null;
        }
        String latest = newestRecord(reads);
        if (latest != null) {
            if (readRepairSettings.enabled()) {
                scheduleRepair(key, () -> {
                    increment(readRepairAttempts);
                    for (ReplicaRead read : reads) {
                        if (!Objects.equals(read.value(), latest)) setRepairValue(key, latest, null, read.node());
                    }
                });
            }
            return ReplicaRecord.liveValue(latest);
        }
        if (!readRepairSettings.enabled()) {
            return reads.stream().map(ReplicaRead::value).filter(Objects::nonNull).findFirst().orElse(null);
        }
        if (readRepairSettings.mode() == ReadRepairMode.QUORUM) {
            return getWithQuorumReadRepair(key, nodes, reads);
        }
        return getWithFastReadRepair(key, nodes, reads);
    }

    private String getWithFastReadRepair(String key, List<Node<String, String>> nodes, List<ReplicaRead> reads)
    {
        for (ReplicaRead read : reads) {
            if (read.value() != null) {
                scheduleRepair(key, () -> repairMissingReplicas(key, read.value(), nodes, read.node()));
                return read.value();
            }
        }
        return null;
    }

    private String getWithQuorumReadRepair(String key, List<Node<String, String>> nodes, List<ReplicaRead> reads)
    {
        Map<String, Integer> counts = new HashMap<>();
        int reachableNodes = 0;
        for (ReplicaRead read : reads) {
            if (read.reachable()) {
                reachableNodes++;
            }
            if (read.value() != null) {
                counts.merge(read.value(), 1, Integer::sum);
            }
        }

        int quorum = readRepairSettings.quorumPolicy() == QuorumPolicy.STRICT
                ? majority(replicationFactor)
                : majority(reachableNodes);
        String winner = null;
        int winnerCount = 0;
        for (Map.Entry<String, Integer> entry : counts.entrySet()) {
            if (entry.getValue() >= quorum && entry.getValue() > winnerCount) {
                winner = entry.getKey();
                winnerCount = entry.getValue();
            }
        }

        if (winner == null) {
            if (!counts.isEmpty()) {
                increment(readRepairConflicts);
            }
            return null;
        }

        String winningValue = winner;
        scheduleRepair(key, () -> repairKnownMissingReplicas(key, winningValue, reads));
        return winningValue;
    }

    private ReplicaRead readReplica(String key, Node<String, String> node)
    {
        try {
            String value = node.get(key);
            if (value != null && (!FlushState.allows(value, flushState.active())
                    || encodedValueExpired(value, System.currentTimeMillis()))) {
                value = null;
            }
            return new ReplicaRead(node, value, true);
        } catch (RuntimeException e) {
            LOG.debugf(e, "Failed to read key %s from node %s, trying next", key, node.id());
            return new ReplicaRead(node, null, false);
        }
    }

    private void scheduleRepair(String key, Runnable task)
    {
        if (closed.get()) {
            return;
        }
        if (!repairsInFlight.add(key)) {
            return;
        }
        if (!tryAcquireRepairSlot()) {
            repairsInFlight.remove(key);
            return;
        }
        Runnable guardedTask = () -> {
            try {
                task.run();
            } finally {
                repairsInFlight.remove(key);
            }
        };
        if (!readRepairSettings.async()) {
            guardedTask.run();
            return;
        }
        try {
            repairExecutor.execute(guardedTask);
        } catch (RejectedExecutionException e) {
            repairsInFlight.remove(key);
            LOG.debug("Read repair task rejected", e);
        }
    }

    private boolean tryAcquireRepairSlot()
    {
        int rateLimit = readRepairSettings.rateLimitPerSecond();
        if (rateLimit <= 0) {
            return true;
        }
        long now = System.nanoTime();
        long interval = TimeUnit.SECONDS.toNanos(1) / rateLimit;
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

    private void repairMissingReplicas(String key, String sourceValue, List<Node<String, String>> nodes,
                                       Node<String, String> sourceNode)
    {
        increment(readRepairAttempts);
        Duration ttl = ttlForRepair(sourceValue, System.currentTimeMillis());
        if (Duration.ZERO.equals(ttl)) {
            return;
        }
        for (Node<String, String> node : nodes) {
            if (Objects.equals(node.id(), sourceNode.id())) {
                continue;
            }
            repairMissingReplica(key, sourceValue, ttl, node);
        }
    }

    private void repairKnownMissingReplicas(String key, String sourceValue, List<ReplicaRead> reads)
    {
        increment(readRepairAttempts);
        Duration ttl = ttlForRepair(sourceValue, System.currentTimeMillis());
        if (Duration.ZERO.equals(ttl)) {
            return;
        }
        for (ReplicaRead read : reads) {
            if (!read.reachable()) {
                continue;
            }
            if (read.value() == null) {
                setRepairValue(key, sourceValue, ttl, read.node());
            } else if (!Objects.equals(read.value(), sourceValue)) {
                increment(readRepairConflicts);
            }
        }
    }

    private void repairMissingReplica(String key, String sourceValue, Duration ttl, Node<String, String> node)
    {
        try {
            String current = node.get(key);
            if (current == null || encodedValueExpired(current, System.currentTimeMillis())) {
                setRepairValue(key, sourceValue, ttl, node);
                return;
            }
            if (!Objects.equals(current, sourceValue)) {
                increment(readRepairConflicts);
            }
        } catch (RuntimeException e) {
            LOG.debugf(e, "Read repair skipped unreachable node %s for key %s", node.id(), key);
        }
    }

    private void setRepairValue(String key, String sourceValue, Duration ttl, Node<String, String> node)
    {
        try {
            if (!FlushState.allows(sourceValue, flushState.active())) return;
            boolean applied = ReplicaRecord.decode(sourceValue) != null
                    ? node.apply(key, sourceValue, null)
                    : node.compareAndSet(key, null, sourceValue, ttl);
            if (applied) {
                increment(readRepairRepairs);
            }
        } catch (RuntimeException e) {
            LOG.debugf(e, "Read repair failed to set key %s on node %s", key, node.id());
        }
    }

    private static Duration ttlForRepair(String encodedValue, long now)
    {
        if (ReplicaRecord.decode(encodedValue) != null) return null;
        StoredValueCodec.StoredValue storedValue = StoredValueCodec.decode(encodedValue);
        if (!storedValue.hasMetadata()) {
            return null;
        }
        long expireAt = storedValue.expireAt();
        if (expireAt <= 0L || expireAt == Long.MAX_VALUE) {
            return null;
        }
        long remaining = expireAt - now;
        return remaining <= 0L ? Duration.ZERO : Duration.ofMillis(remaining);
    }

    private static boolean encodedValueExpired(String encodedValue, long now)
    {
        if (ReplicaRecord.decode(encodedValue) != null) return false;
        StoredValueCodec.StoredValue storedValue = StoredValueCodec.decode(encodedValue);
        return storedValue.hasMetadata() && storedValue.expired(now);
    }

    public boolean delete(String key)
    {
        FlushState.Generation generation = flushState.active();
        List<Node<String, String>> nodes = replicas(key);
        if (nodes.size() < writeQuorum(nodes.size())) return false;
        List<ReplicaRead> reads = readAll(key, nodes);
        if (strict() && reachable(reads) < writeQuorum(nodes.size())) return false;
        String newest = newestRecord(reads);
        boolean exists = newest != null ? ReplicaRecord.liveValue(newest) != null
                : reads.stream().anyMatch(read -> ReplicaRecord.liveValue(read.value()) != null);
        if (!exists) return false;
        String tombstone = ReplicaRecord.create(null, null, newestRevision(reads), generation).encode();
        return replicate(key, tombstone, nodes, null);
    }

    public boolean compareAndSwap(String key, String value, long expectedCas, Duration ttl)
    {
        return conditionalWrite(key, value, ttl, expectedCas, false);
    }

    public void clear()
    {
        scheduleClear(Duration.ZERO);
    }

    public void scheduleClear(Duration delay)
    {
        if (delay.isNegative()) throw new IllegalArgumentException("Negative flush delay");
        long delayMillis = delay.toMillis();
        List<Node<String, String>> nodes;
        FlushState.Snapshot plan;
        synchronized (ring) {
            nodes = ring.nodes();
            if (fixedPlacement != null && !nodes.stream().map(Node::id).toList().containsAll(fixedPlacement.nodes())) {
                throw new IllegalStateException("Configured cluster members unavailable for flush");
            }
            if (nodes.isEmpty()) throw new IllegalStateException("No cluster members available for flush");
            plan = flushState.schedule(delayMillis);
        }
        IllegalStateException failure = null;
        for (Node<String, String> node : nodes) {
            try {
                node.installFlush(plan);
            } catch (RuntimeException e) {
                if (failure == null) failure = new IllegalStateException("Flush was not acknowledged by every member");
                failure.addSuppressed(e);
            }
        }
        if (failure != null) throw failure;
        if (delayMillis > 0 && System.currentTimeMillis() >= plan.activateAtMillis()) {
            throw new IllegalStateException("Flush deadline elapsed before all members acknowledged");
        }
    }

    @Override
    public void close()
    {
        if (closed.compareAndSet(false, true)) {
            repairExecutor.shutdownNow();
        }
    }

    private static Counter counter(MetricsRegistry metrics, String name)
    {
        return metrics == null ? null : metrics.counter(name);
    }

    private static ExecutorService boundedExecutor(String threadNamePrefix, int maxThreads, int queueCapacity)
    {
        return new ThreadPoolExecutor(
                maxThreads,
                maxThreads,
                0L,
                TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(queueCapacity),
                Thread.ofVirtual().name(threadNamePrefix, 0).factory(),
                new ThreadPoolExecutor.AbortPolicy());
    }

    private static void increment(Counter counter)
    {
        if (counter != null) {
            counter.inc();
        }
    }

    private record ReplicaRead(Node<String, String> node, String value, boolean reachable)
    {
    }
}
