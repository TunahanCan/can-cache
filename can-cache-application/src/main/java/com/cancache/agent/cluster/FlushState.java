package com.cancache.agent.cluster;

import java.nio.ByteBuffer;
import java.util.Base64;
import java.util.Objects;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.LongSupplier;

/** The current data generation and, at most, one scheduled flush. */
public final class FlushState
{
    public static final int WIRE_BYTES = 5 * Long.BYTES;

    public record Generation(long revision, long issuer) implements Comparable<Generation> {
        public static final Generation INITIAL = new Generation(0, 0);

        public Generation {
            if (revision < 0 || revision == Long.MAX_VALUE || (revision == 0 && issuer != 0)) {
                throw new IllegalArgumentException("Invalid flush generation");
            }
        }

        @Override
        public int compareTo(Generation other) {
            int order = Long.compare(revision, other.revision);
            return order != 0 ? order : Long.compareUnsigned(issuer, other.issuer);
        }
    }

    public record Snapshot(Generation active, Generation latest, long activateAtMillis)
    {
        public static final Snapshot EMPTY = new Snapshot(Generation.INITIAL, Generation.INITIAL, 0);
        public Snapshot {
            Objects.requireNonNull(active);
            Objects.requireNonNull(latest);
            if (active.compareTo(latest) > 0 || activateAtMillis < 0
                    || (latest.compareTo(active) > 0 && activateAtMillis == 0)) {
                throw new IllegalArgumentException("Invalid flush state");
            }
        }

        public boolean isEmpty() {
            return latest.equals(Generation.INITIAL);
        }

        public byte[] bytes() {
            return ByteBuffer.allocate(WIRE_BYTES).putLong(active.revision()).putLong(active.issuer())
                    .putLong(latest.revision()).putLong(latest.issuer()).putLong(activateAtMillis).array();
        }

        public String encode() {
            return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes());
        }

        public static Snapshot decode(String encoded) {
            return fromBytes(Base64.getUrlDecoder().decode(encoded));
        }

        public static Snapshot fromBytes(byte[] bytes) {
            if (bytes.length != WIRE_BYTES) throw new IllegalArgumentException("Invalid flush frame length");
            ByteBuffer input = ByteBuffer.wrap(bytes);
            return new Snapshot(new Generation(input.getLong(), input.getLong()),
                    new Generation(input.getLong(), input.getLong()), input.getLong());
        }

        private boolean due(long now) {
            return !active.equals(latest) && now >= activateAtMillis;
        }

        private Snapshot activate(long now) {
            return due(now) ? new Snapshot(latest, latest, activateAtMillis) : this;
        }
    }

    private final LongSupplier clock;
    private final long issuer = ThreadLocalRandom.current().nextLong();
    private volatile Snapshot state = Snapshot.EMPTY;

    public FlushState() {
        this(System::currentTimeMillis);
    }

    FlushState(LongSupplier clock) {
        this.clock = clock;
    }

    public Snapshot snapshot() {
        Snapshot current = state;
        if (current.active().equals(current.latest()) || !current.due(clock.getAsLong())) return current;
        synchronized (this) {
            state = state.activate(clock.getAsLong());
            return state;
        }
    }

    public Generation active() {
        return snapshot().active();
    }

    public synchronized Snapshot schedule(long delayMillis) {
        long now = clock.getAsLong();
        Snapshot current = state.activate(now);
        Generation next = new Generation(Math.max(now, current.latest().revision() + 1), issuer);
        state = new Snapshot(current.active(), next, Math.addExact(now, delayMillis)).activate(now);
        return state;
    }

    public synchronized void merge(Snapshot incoming) {
        long now = clock.getAsLong();
        Snapshot current = state.activate(now);
        Generation active = current.active().compareTo(incoming.active()) >= 0
                ? current.active() : incoming.active();
        Snapshot latest = current.latest().compareTo(incoming.latest()) >= 0 ? current : incoming;
        state = new Snapshot(active, latest.latest(), latest.activateAtMillis()).activate(now);
    }

    public static boolean allows(Object value, Generation cutoff) {
        if (cutoff.equals(Generation.INITIAL)) return true;
        return value instanceof String encoded && ReplicaRecord.generationOf(encoded).compareTo(cutoff) >= 0;
    }
}
