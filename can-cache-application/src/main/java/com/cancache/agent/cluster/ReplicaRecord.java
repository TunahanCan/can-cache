package com.cancache.agent.cluster;

import com.cancache.agent.core.StoredValueCodec;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

/** Internal replication envelope. A deletion is a versioned record, not a missing replica. */
public record ReplicaRecord(long revision, String writer, long expireAt, String value) {
    private static final String PREFIX = "!can-cache:1!";
    private static final String WRITER = UUID.randomUUID().toString();
    private static final AtomicLong CLOCK = new AtomicLong();

    public static ReplicaRecord create(String value, Duration ttl, long observedRevision) {
        long revision = CLOCK.updateAndGet(previous ->
                Math.max(System.currentTimeMillis(), Math.max(previous, observedRevision) + 1));
        long expireAt = 0;
        if (ttl != null && ttl.isZero()) expireAt = System.currentTimeMillis();
        if (ttl != null && !ttl.isNegative() && !ttl.isZero()) {
            try { expireAt = Math.addExact(System.currentTimeMillis(), ttl.toMillis()); }
            catch (ArithmeticException e) { expireAt = Long.MAX_VALUE; }
        }
        return new ReplicaRecord(revision, WRITER, expireAt, value);
    }

    public String encode() {
        return PREFIX + revision + ":" + writer + ":" + expireAt + ":" +
                (value == null ? "-" : Base64.getEncoder().encodeToString(value.getBytes(StandardCharsets.UTF_8)));
    }

    public static ReplicaRecord decode(String encoded) {
        if (encoded == null || !encoded.startsWith(PREFIX)) return null;
        String[] parts = encoded.substring(PREFIX.length()).split(":", 4);
        if (parts.length != 4) throw new IllegalArgumentException("Invalid replica record");
        return new ReplicaRecord(Long.parseLong(parts[0]), parts[1], Long.parseLong(parts[2]),
                parts[3].equals("-") ? null : new String(Base64.getDecoder().decode(parts[3]), StandardCharsets.UTF_8));
    }

    public int compareVersion(ReplicaRecord other) {
        int order = Long.compare(revision, other.revision);
        return order != 0 ? order : writer.compareTo(other.writer);
    }

    public String liveValue(long now) {
        if (value == null || (expireAt > 0 && now >= expireAt)) return null;
        return StoredValueCodec.decode(value).expired(now) ? null : value;
    }

    public static String liveValue(String encoded) {
        ReplicaRecord record = decode(encoded);
        if (record != null) return record.liveValue(System.currentTimeMillis());
        return encoded == null || StoredValueCodec.decode(encoded).expired(System.currentTimeMillis()) ? null : encoded;
    }

    /** Atomic storage predicates use this while holding the key's segment lock. */
    public static boolean mayApply(Object current, Object incoming) {
        if (!(incoming instanceof String next)) return true;
        ReplicaRecord update = decode(next);
        if (update == null) return !(current instanceof String old) || decode(old) == null;
        ReplicaRecord previous = current instanceof String old ? decode(old) : null;
        return previous == null || update.compareVersion(previous) > 0 || update.equals(previous);
    }
}
