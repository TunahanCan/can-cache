package com.cancache.agent.cluster;

import com.cancache.agent.cluster.handoff.CasHint;
import com.cancache.agent.cluster.handoff.DeleteHint;
import com.cancache.agent.cluster.handoff.HandoffRejectedException;
import com.cancache.agent.cluster.handoff.Hint;
import com.cancache.agent.cluster.handoff.SetHint;
import com.cancache.agent.metric.Counter;
import com.cancache.agent.metric.MetricsRegistry;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.jboss.logging.Logger;

import java.time.Duration;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/** Bounded, in-memory replication backlog. Admission fails rather than evicting accepted writes. */
public final class HintedHandoffService {
    private static final Logger LOG = Logger.getLogger(HintedHandoffService.class);
    private static final long ENTRY_OVERHEAD_BYTES = 512;
    private static final long NODE_OVERHEAD_BYTES = 256;

    public record Settings(int maxHintsPerNode, int maxHints, long maxBytesPerNode,
                           long maxBytes, int maxNodes, Duration maxAge) {
        public Settings {
            Objects.requireNonNull(maxAge, "maxAge");
            if (maxHintsPerNode < 1 || maxHints < 1 || maxBytesPerNode < 1 || maxBytes < 1 || maxNodes < 1
                    || maxAge.isNegative() || maxAge.isZero() || maxAge.toMillis() < 1) {
                throw new IllegalArgumentException("Hinted handoff limits and max-age must be positive");
            }
        }

        public static Settings defaults() {
            return new Settings(10_000, 100_000, 16L * 1024 * 1024, 64L * 1024 * 1024,
                    256, Duration.ofHours(1));
        }
    }

    public record Snapshot(int hints, long bytes, int nodes, long oldestAgeMillis) {}

    private final Object admissionLock = new Object();
    private final Map<String, NodeQueue> queues = new HashMap<>();
    private final TreeSet<PendingHint> expirations = new TreeSet<>(Comparator
            .comparingLong((PendingHint pending) -> pending.expiresAt).thenComparingLong(pending -> pending.sequence));
    private final Settings settings;
    private final LongSupplier clockMillis;
    private final FlushState flushState;
    private FlushState.Generation prunedGeneration = FlushState.Generation.INITIAL;
    private final Counter enqueued;
    private final Counter replayed;
    private final Counter replayFailures;
    private final Counter rejected;
    private final Counter coalesced;
    private final Counter expired;
    private final Counter obsolete;
    private int pendingCount;
    private long pendingBytes;
    private long nextSequence;

    public HintedHandoffService(MetricsRegistry metrics) {
        this(metrics, Settings.defaults());
    }

    public HintedHandoffService(MetricsRegistry metrics, Settings settings) {
        this(metrics, settings, null);
    }

    public HintedHandoffService(MetricsRegistry metrics, Settings settings, MeterRegistry registry) {
        this(metrics, settings, registry, () -> TimeUnit.NANOSECONDS.toMillis(System.nanoTime()));
    }

    HintedHandoffService(MetricsRegistry metrics, Settings settings, MeterRegistry registry, LongSupplier clockMillis) {
        this(metrics, settings, registry, clockMillis, new FlushState());
    }

    public HintedHandoffService(MetricsRegistry metrics, Settings settings, MeterRegistry registry, FlushState flushState) {
        this(metrics, settings, registry, () -> TimeUnit.NANOSECONDS.toMillis(System.nanoTime()), flushState);
    }

    private HintedHandoffService(MetricsRegistry metrics, Settings settings, MeterRegistry registry,
                                LongSupplier clockMillis, FlushState flushState) {
        this.settings = Objects.requireNonNull(settings, "settings");
        this.clockMillis = Objects.requireNonNull(clockMillis, "clockMillis");
        this.flushState = Objects.requireNonNull(flushState, "flushState");
        enqueued = counter(metrics, "enqueued");
        replayed = counter(metrics, "replayed");
        replayFailures = counter(metrics, "failures");
        rejected = counter(metrics, "rejected");
        coalesced = counter(metrics, "coalesced");
        expired = counter(metrics, "expired");
        obsolete = counter(metrics, "obsolete");
        if (registry != null) {
            Gauge.builder("hinted_handoff_pending_hints", this, service -> service.snapshot().hints()).register(registry);
            Gauge.builder("hinted_handoff_pending_bytes", this, service -> service.snapshot().bytes()).register(registry);
            Gauge.builder("hinted_handoff_pending_nodes", this, service -> service.snapshot().nodes()).register(registry);
            Gauge.builder("hinted_handoff_oldest_age_seconds", this,
                    service -> service.snapshot().oldestAgeMillis() / 1000.0).register(registry);
        }
    }

    private static Counter counter(MetricsRegistry metrics, String suffix) {
        String name = "hinted_handoff_" + suffix + "_total";
        return metrics == null ? new Counter(name) : metrics.counter(name);
    }

    FlushState flushState() {
        return flushState;
    }

    public void recordSet(String nodeId, String key, String value, Duration ttl) {
        enqueue(nodeId, new SetHint(key, value, ttl));
    }

    public void recordDelete(String nodeId, String key) {
        enqueue(nodeId, new DeleteHint(key));
    }

    public void recordCas(String nodeId, String key, String value, long expectedCas, Duration ttl) {
        enqueue(nodeId, new CasHint(key, value, expectedCas, ttl));
    }

    private void enqueue(String nodeId, Hint hint) {
        Objects.requireNonNull(nodeId, "nodeId");
        long bytes = ENTRY_OVERHEAD_BYTES + stringBytes(key(hint)) + stringBytes(value(hint));
        long nodeBytes = NODE_OVERHEAD_BYTES + stringBytes(nodeId);
        if (bytes > settings.maxBytesPerNode() - nodeBytes || bytes > settings.maxBytes() - nodeBytes) {
            throw reject("hint-too-large");
        }
        // Version metadata alone is retained; do not keep a decoded copy of the value.
        ReplicaRecord record = hint instanceof SetHint set ? ReplicaRecord.decode(set.value()) : null;
        Version version = record == null ? null : Version.of(record);
        if (version != null) {
            bytes += 64 + stringBytes(version.writer());
            SetHint set = (SetHint) hint;
            // The envelope carries absolute expiration and must survive as a version marker.
            hint = new SetHint(set.key(), set.value(), null);
        }
        synchronized (admissionLock) {
            long now = clockMillis.getAsLong();
            expireLocked(now);
            if (flushed(version, prunedGeneration)) {
                obsolete.inc();
                return;
            }
            NodeQueue queue = queues.get(nodeId);
            if (queue != null && now - queue.head.oldestAcceptedAt >= settings.maxAge().toMillis()) {
                throw reject("max-age");
            }
            PendingHint tail = queue == null ? null : queue.tail;
            if (version != null && tail != null && tail != queue.inFlight && tail.version != null
                    && key(hint).equals(key(tail.hint))) {
                int order = version.compareTo(tail.version);
                if (order < 0 || (order == 0 && Objects.equals(value(hint), value(tail.hint)))) {
                    enqueued.inc();
                    coalesced.inc();
                    return;
                }
                if (order == 0) throw reject("conflicting-version");
                checkBytes(queue.bytes, pendingBytes, bytes - tail.bytes);
                PendingHint replacement = new PendingHint(queue, hint, bytes, version, now,
                        tail.oldestAcceptedAt, ++nextSequence);
                removeLocked(tail, false);
                addLocked(queue, replacement);
                enqueued.inc();
                coalesced.inc();
                return;
            }
            if (pendingCount >= settings.maxHints()) throw reject("total-count");
            if (queue != null && queue.size >= settings.maxHintsPerNode()) throw reject("node-count");
            if (queue == null && queues.size() >= settings.maxNodes()) throw reject("node-limit");
            checkBytes(queue == null ? nodeBytes : queue.bytes, pendingBytes,
                    bytes, queue == null ? nodeBytes : 0);
            if (queue == null) {
                queue = new NodeQueue(nodeId, nodeBytes);
                queues.put(nodeId, queue);
                pendingBytes += nodeBytes;
            }
            addLocked(queue, new PendingHint(queue, hint, bytes, version, now, now, ++nextSequence));
            enqueued.inc();
            expireLocked(now);
        }
    }

    private void checkBytes(long nodeUsed, long totalUsed, long additional) {
        checkBytes(nodeUsed, totalUsed, additional, 0);
    }

    private void checkBytes(long nodeUsed, long totalUsed, long additional, long newNodeBytes) {
        if (additional > settings.maxBytesPerNode() - nodeUsed) throw reject("node-bytes");
        if (additional > settings.maxBytes() - totalUsed - newNodeBytes) throw reject("total-bytes");
    }

    private HandoffRejectedException reject(String reason) {
        rejected.inc();
        return new HandoffRejectedException(reason);
    }

    private void addLocked(NodeQueue queue, PendingHint pending) {
        pending.previous = queue.tail;
        if (queue.tail == null) queue.head = pending;
        else queue.tail.next = pending;
        queue.tail = pending;
        pending.linked = true;
        queue.size++;
        queue.bytes += pending.bytes;
        pendingBytes += pending.bytes;
        pendingCount++;
        if (pending.lifetimeMillis >= 0) expirations.add(pending);
    }

    private void removeLocked(PendingHint pending, boolean cleanup) {
        NodeQueue queue = pending.owner;
        if (!unlinkLocked(pending)) return;
        expirations.remove(pending);
        if (cleanup && queue.head == null && queue.inFlight == null && queues.remove(queue.id, queue)) {
            pendingBytes -= queue.bytes;
        }
    }

    private boolean unlinkLocked(PendingHint pending) {
        if (!pending.linked) return false;
        NodeQueue queue = pending.owner;
        if (pending.previous == null) queue.head = pending.next;
        else pending.previous.next = pending.next;
        if (pending.next == null) queue.tail = pending.previous;
        else pending.next.previous = pending.previous;
        pending.previous = null;
        pending.next = null;
        pending.linked = false;
        queue.size--;
        queue.bytes -= pending.bytes;
        pendingBytes -= pending.bytes;
        pendingCount--;
        return true;
    }

    private void expireLocked(long now) {
        FlushState.Generation cutoff = flushState.active();
        if (!prunedGeneration.equals(cutoff)) {
            // Do not unlink an owned in-flight hint here. Its finally block checks the fence.
            var queuesIterator = queues.values().iterator();
            while (queuesIterator.hasNext()) {
                NodeQueue queue = queuesIterator.next();
                for (PendingHint pending = queue.head; pending != null; ) {
                    PendingHint next = pending.next;
                    if (queue.inFlight != pending && flushed(pending.version, cutoff)) {
                        removeLocked(pending, false);
                        obsolete.inc();
                    }
                    pending = next;
                }
                if (queue.head == null && queue.inFlight == null) {
                    queuesIterator.remove();
                    pendingBytes -= queue.bytes;
                }
            }
            prunedGeneration = cutoff;
        }
        var iterator = expirations.iterator();
        while (iterator.hasNext()) {
            PendingHint pending = iterator.next();
            if (pending.expiresAt > now) break;
            if (pending.owner.inFlight == pending) continue;
            iterator.remove();
            // Removal from the expiry index already happened through its iterator.
            NodeQueue queue = pending.owner;
            unlinkLocked(pending);
            if (queue.head == null && queue.inFlight == null && queues.remove(queue.id, queue)) {
                pendingBytes -= queue.bytes;
            }
            expired.inc();
        }
    }

    private static boolean flushed(Version version, FlushState.Generation cutoff) {
        FlushState.Generation generation = version == null ? FlushState.Generation.INITIAL : version.generation();
        return generation.compareTo(cutoff) < 0;
    }

    public int pendingFor(String nodeId) {
        synchronized (admissionLock) {
            expireLocked(clockMillis.getAsLong());
            NodeQueue queue = queues.get(nodeId);
            return queue == null ? 0 : queue.size;
        }
    }

    public Snapshot snapshot() {
        synchronized (admissionLock) {
            long now = clockMillis.getAsLong();
            expireLocked(now);
            long oldest = 0;
            for (NodeQueue queue : queues.values()) {
                oldest = Math.max(oldest, now - queue.head.oldestAcceptedAt);
            }
            return new Snapshot(pendingCount, pendingBytes, queues.size(), oldest);
        }
    }

    public void replay(String nodeId, Node<String, String> node) {
        Objects.requireNonNull(nodeId, "nodeId");
        Objects.requireNonNull(node, "node");
        NodeQueue queue;
        synchronized (admissionLock) {
            expireLocked(clockMillis.getAsLong());
            queue = queues.get(nodeId);
        }
        if (queue == null) return;
        // Network I/O never holds the admission lock, and only one replay owns a node's head.
        synchronized (queue.replayLock) {
            int remaining;
            synchronized (admissionLock) {
                remaining = queue.size;
            }
            while (remaining-- > 0) {
                PendingHint pending;
                Hint attempt;
                synchronized (admissionLock) {
                    long now = clockMillis.getAsLong();
                    expireLocked(now);
                    if (queues.get(nodeId) != queue || queue.head == null) return;
                    pending = queue.head;
                    queue.inFlight = pending;
                    attempt = pending.forReplay(now);
                }
                boolean completed = false;
                boolean applied = false;
                // Failed conditional CAS/delete is terminal. A SET may have been
                // refused by cache admission, so confirm supersession before removing it.
                boolean terminalFalse = !(pending.hint instanceof SetHint);
                try {
                    applied = attempt.replay(node);
                    if (!applied && pending.version != null) {
                        String current = node.get(key(pending.hint));
                        ReplicaRecord currentRecord = ReplicaRecord.decode(current);
                        terminalFalse = Objects.equals(current, value(pending.hint))
                                || (currentRecord != null && Version.of(currentRecord)
                                .compareTo(pending.version) > 0);
                    }
                    completed = true;
                    if (applied) replayed.inc();
                    else if (terminalFalse) obsolete.inc();
                    else replayFailures.inc();
                } catch (RuntimeException error) {
                    replayFailures.inc();
                    LOG.debugf(error, "Failed to replay hint for node %s", nodeId);
                } finally {
                    synchronized (admissionLock) {
                        queue.inFlight = null;
                        if (completed && (applied || terminalFalse)) {
                            removeLocked(pending, true);
                        } else if (flushed(pending.version, flushState.active())) {
                            removeLocked(pending, true);
                            obsolete.inc();
                        }
                    }
                }
                if (!completed || (!applied && !terminalFalse)) return;
            }
        }
    }

    private static String key(Hint hint) {
        return switch (hint) {
            case SetHint set -> set.key();
            case CasHint cas -> cas.key();
            case DeleteHint delete -> delete.key();
            default -> throw new IllegalArgumentException("Unsupported hint type");
        };
    }

    private static String value(Hint hint) {
        return switch (hint) {
            case SetHint set -> set.value();
            case CasHint cas -> cas.value();
            default -> null;
        };
    }

    private static long stringBytes(String value) {
        return value == null ? 0 : 2L * value.length();
    }

    private record Version(long revision, String writer, FlushState.Generation generation) implements Comparable<Version> {
        static Version of(ReplicaRecord record) {
            return new Version(record.revision(), record.writer(), record.generation());
        }

        @Override
        public int compareTo(Version other) {
            int generationOrder = generation.compareTo(other.generation);
            if (generationOrder != 0) return generationOrder;
            int order = Long.compare(revision, other.revision);
            return order == 0 ? writer.compareTo(other.writer) : order;
        }
    }

    private static final class NodeQueue {
        final String id;
        final Object replayLock = new Object();
        PendingHint head;
        PendingHint tail;
        int size;
        long bytes;
        PendingHint inFlight;

        NodeQueue(String id, long bytes) {
            this.id = id;
            this.bytes = bytes;
        }
    }

    private static final class PendingHint {
        final NodeQueue owner;
        final Hint hint;
        final long bytes;
        final Version version;
        final long oldestAcceptedAt;
        final long lifetimeMillis;
        final long expiresAt;
        final long sequence;
        PendingHint previous;
        PendingHint next;
        boolean linked;

        PendingHint(NodeQueue owner, Hint hint, long bytes, Version version,
                    long recordedAt, long oldestAcceptedAt, long sequence) {
            this.owner = owner;
            this.hint = hint;
            this.bytes = bytes;
            this.version = version;
            this.oldestAcceptedAt = oldestAcceptedAt;
            this.sequence = sequence;
            Duration ttl = hint instanceof SetHint set ? set.ttl() : hint instanceof CasHint cas ? cas.ttl() : null;
            long lifetime = -1;
            if (ttl != null && !ttl.isZero() && !ttl.isNegative()) {
                try { lifetime = ttl.toMillis(); }
                catch (ArithmeticException overflow) { lifetime = Long.MAX_VALUE; }
            }
            lifetimeMillis = lifetime;
            long deadline;
            try { deadline = lifetime < 0 ? Long.MAX_VALUE : Math.addExact(recordedAt, lifetime); }
            catch (ArithmeticException overflow) { deadline = Long.MAX_VALUE; }
            expiresAt = deadline;
        }

        Hint forReplay(long now) {
            if (lifetimeMillis < 0) return hint;
            long remainingMillis;
            try { remainingMillis = Math.subtractExact(expiresAt, now); }
            catch (ArithmeticException overflow) { remainingMillis = Long.MAX_VALUE; }
            Duration remaining = Duration.ofMillis(Math.max(1, remainingMillis));
            if (hint instanceof SetHint set) return new SetHint(set.key(), set.value(), remaining);
            CasHint cas = (CasHint) hint;
            return new CasHint(cas.key(), cas.value(), cas.expectedCas(), remaining);
        }
    }
}
