package com.cancache.agent.cluster;

import com.cancache.agent.core.StoredValueCodec;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

/** Internal replication envelope. A deletion is a versioned record, not a missing replica. */
public record ReplicaRecord(long revision, String writer, long expireAt, String value,
                            FlushState.Generation generation) {
    private static final String PREFIX = "!can-cache:1!";
    private static final String FENCED_PREFIX = "!can-cache:2!";
    // Header of the standard replica envelope plus enough payload to see the nested StoredValue metadata.
    private static final int MAX_INSPECTED_BYTES = 192;
    private static final int ENCODED_STORED_VALUE_HEADER = ((StoredValueCodec.ENCODED_METADATA_BYTES + 2) / 3) * 4;
    private static final String WRITER = UUID.randomUUID().toString();
    private static final AtomicLong CLOCK = new AtomicLong();

    public ReplicaRecord(long revision, String writer, long expireAt, String value) {
        this(revision, writer, expireAt, value, FlushState.Generation.INITIAL);
    }

    public static ReplicaRecord create(String value, Duration ttl, long observedRevision) {
        return create(value, ttl, observedRevision, FlushState.Generation.INITIAL);
    }

    public static ReplicaRecord create(String value, Duration ttl, long observedRevision,
                                       FlushState.Generation generation) {
        long revision = CLOCK.updateAndGet(previous ->
                Math.max(System.currentTimeMillis(), Math.max(previous, observedRevision) + 1));
        long expireAt = 0;
        if (ttl != null && ttl.isZero()) expireAt = System.currentTimeMillis();
        if (ttl != null && !ttl.isNegative() && !ttl.isZero()) {
            try { expireAt = Math.addExact(System.currentTimeMillis(), ttl.toMillis()); }
            catch (ArithmeticException e) { expireAt = Long.MAX_VALUE; }
        }
        return new ReplicaRecord(revision, WRITER, expireAt, value, generation);
    }

    public String encode() {
        String prefix = generation.equals(FlushState.Generation.INITIAL) ? PREFIX
                : FENCED_PREFIX + generation.revision() + ":" + generation.issuer() + ":";
        return prefix + revision + ":" + writer + ":" + expireAt + ":" +
                (value == null ? "-" : Base64.getEncoder().encodeToString(value.getBytes(StandardCharsets.UTF_8)));
    }

    public static ReplicaRecord decode(String encoded) {
        if (encoded == null) return null;
        FlushState.Generation generation = generationOf(encoded);
        int offset;
        if (encoded.startsWith(FENCED_PREFIX)) {
            offset = encoded.indexOf(':', encoded.indexOf(':', FENCED_PREFIX.length()) + 1) + 1;
        } else if (encoded.startsWith(PREFIX)) {
            offset = PREFIX.length();
        } else {
            return null;
        }
        String[] parts = encoded.substring(offset).split(":", 4);
        if (parts.length != 4) throw new IllegalArgumentException("Invalid replica record");
        return new ReplicaRecord(Long.parseLong(parts[0]), parts[1], Long.parseLong(parts[2]),
                parts[3].equals("-") ? null : new String(Base64.getDecoder().decode(parts[3]), StandardCharsets.UTF_8),
                generation);
    }

    static FlushState.Generation generationOf(String encoded) {
        if (!encoded.startsWith(FENCED_PREFIX)) return FlushState.Generation.INITIAL;
        int revisionEnd = encoded.indexOf(':', FENCED_PREFIX.length());
        int issuerEnd = revisionEnd < 0 ? -1 : encoded.indexOf(':', revisionEnd + 1);
        if (issuerEnd < 0) throw new IllegalArgumentException("Invalid replica generation");
        return new FlushState.Generation(Long.parseLong(encoded, FENCED_PREFIX.length(), revisionEnd, 10),
                Long.parseLong(encoded, revisionEnd + 1, issuerEnd, 10));
    }

    public int compareVersion(ReplicaRecord other) {
        int generationOrder = generation.compareTo(other.generation);
        if (generationOrder != 0) return generationOrder;
        int order = Long.compare(revision, other.revision);
        return order != 0 ? order : writer.compareTo(other.writer);
    }

    public String liveValue(long now) {
        if (value == null || (expireAt > 0 && now >= expireAt)) return null;
        return StoredValueCodec.decode(value).expired(now) ? null : value;
    }

    public static String liveValue(String encoded) {
        return liveValue(encoded, System.currentTimeMillis());
    }

    public static String liveValue(String encoded, long now) {
        ReplicaRecord record = decode(encoded);
        if (record != null) return record.liveValue(now);
        return encoded == null || StoredValueCodec.decode(encoded).expired(now) ? null : encoded;
    }

    /** Inspect the two headers without copying or decoding the complete payload on the common path. */
    public static boolean isLiveUtf8(byte[] encoded, long now, FlushState.Generation cutoff) {
        String prefix = new String(encoded, 0, Math.min(encoded.length, MAX_INSPECTED_BYTES), StandardCharsets.US_ASCII);
        try {
            if (!FlushState.allows(prefix, cutoff)) return false;
            int offset;
            if (prefix.startsWith(FENCED_PREFIX)) {
                int generationEnd = prefix.indexOf(':', prefix.indexOf(':', FENCED_PREFIX.length()) + 1);
                offset = generationEnd + 1;
            } else if (prefix.startsWith(PREFIX)) {
                offset = PREFIX.length();
            } else {
                return !StoredValueCodec.headerIndicatesExpired(prefix, now) || isLiveLegacyOrIncomplete(encoded, now, cutoff);
            }

            int revisionEnd = prefix.indexOf(':', offset);
            int writerEnd = revisionEnd < 0 ? -1 : prefix.indexOf(':', revisionEnd + 1);
            int expiryEnd = writerEnd < 0 ? -1 : prefix.indexOf(':', writerEnd + 1);
            if (expiryEnd < 0) return isLiveLegacyOrIncomplete(encoded, now, cutoff);
            long expireAt = Long.parseLong(prefix, writerEnd + 1, expiryEnd, 10);
            if (expireAt > 0L && now >= expireAt) return false;

            int payloadStart = expiryEnd + 1;
            int payloadSize = encoded.length - payloadStart;
            if (payloadSize == 1 && encoded[payloadStart] == '-') return false;
            int payloadHeaderEnd = payloadStart + Math.min(payloadSize, ENCODED_STORED_VALUE_HEADER);
            if (payloadHeaderEnd > prefix.length()) return isLiveLegacyOrIncomplete(encoded, now, cutoff);
            byte[] storedValueHeader = Base64.getDecoder().decode(prefix.substring(payloadStart, payloadHeaderEnd));
            return !StoredValueCodec.headerIndicatesExpired(new String(storedValueHeader, StandardCharsets.US_ASCII), now)
                    || isLiveLegacyOrIncomplete(encoded, now, cutoff);
        } catch (IllegalArgumentException invalidOrIncompleteHeader) {
            return isLiveLegacyOrIncomplete(encoded, now, cutoff);
        }
    }

    private static boolean isLiveLegacyOrIncomplete(byte[] encoded, long now, FlushState.Generation cutoff) {
        String complete = new String(encoded, StandardCharsets.UTF_8);
        return FlushState.allows(complete, cutoff) && liveValue(complete, now) != null;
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
