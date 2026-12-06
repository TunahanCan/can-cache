package com.cancache.agent.core;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Objects;

/**
 * cancached text protokolü için değerleri CAS, bayrak ve TTL bilgileriyle birlikte
 * tek bir Base64 kodlu dize halinde serileştiren yardımcı sınıf. Ağ katmanı ile
 * önbellek motoru aynı kodu paylaşarak değerleri güvenli bir şekilde dekode edip
 * düzenleyebilir.
 */
public final class StoredValueCodec {
    private static final int METADATA_BYTES = 20;
    /** Number of Base64 bytes that cover the stored value metadata. */
    public static final int ENCODED_METADATA_BYTES = ((METADATA_BYTES + 2) / 3) * 4;

    private StoredValueCodec() {
    }

    public static StoredValue decode(String encoded) {
        Objects.requireNonNull(encoded, "encoded");
        try {
            byte[] data = Base64.getDecoder().decode(encoded);
            if (data.length < METADATA_BYTES) {
                return legacy(encoded);
            }
            ByteBuffer buffer = ByteBuffer.wrap(data).order(ByteOrder.BIG_ENDIAN);
            long cas = buffer.getLong();
            int flags = buffer.getInt();
            long expireAt = buffer.getLong();
            byte[] value = new byte[data.length - METADATA_BYTES];
            buffer.get(value);
            return new StoredValue(value, flags, cas, expireAt, true);
        } catch (IllegalArgumentException e) {
            return legacy(encoded);
        }
    }

    public static String encode(StoredValue value) {
        Objects.requireNonNull(value, "value");
        ByteBuffer buffer = ByteBuffer.allocate(METADATA_BYTES + value.value.length).order(ByteOrder.BIG_ENDIAN);
        buffer.putLong(value.cas);
        buffer.putInt(value.flags);
        buffer.putLong(value.expireAt);
        buffer.put(value.value);
        return Base64.getEncoder().encodeToString(buffer.array());
    }

    /** An expired header is tentative until the rest of its Base64 value is known to be valid. */
    public static boolean headerIndicatesExpired(String prefix, long now) {
        if (prefix.length() < ENCODED_METADATA_BYTES - 1) return false;
        try {
            byte[] decoded = Base64.getDecoder().decode(prefix.substring(0, Math.min(ENCODED_METADATA_BYTES, prefix.length())));
            if (decoded.length < METADATA_BYTES) return false;
            long expireAt = ByteBuffer.wrap(decoded).getLong(Long.BYTES + Integer.BYTES);
            return expireAt > 0L && expireAt != Long.MAX_VALUE && now >= expireAt;
        } catch (IllegalArgumentException invalidHeader) {
            return false;
        }
    }

    private static StoredValue legacy(String raw) {
        byte[] bytes = raw.getBytes(StandardCharsets.UTF_8);
        return new StoredValue(bytes, 0, 0L, 0L, false);
    }

    public static final class StoredValue {
        private final byte[] value;
        private final int flags;
        private final long cas;
        private final long expireAt;
        private final boolean hasMetadata;

        public StoredValue(byte[] value, int flags, long cas, long expireAt) {
            this(value, flags, cas, expireAt, true);
        }

        private StoredValue(byte[] value, int flags, long cas, long expireAt, boolean hasMetadata) {
            this.value = Objects.requireNonNull(value, "value");
            this.flags = flags;
            this.cas = cas;
            this.expireAt = expireAt;
            this.hasMetadata = hasMetadata;
        }

        public byte[] value() {
            return value;
        }

        public int flags() {
            return flags;
        }

        public long cas() {
            return cas;
        }

        public long expireAt() {
            return expireAt;
        }

        public boolean hasMetadata() {
            return hasMetadata;
        }

        public boolean expired(long now) {
            return expireAt > 0 && expireAt != Long.MAX_VALUE && now >= expireAt;
        }

        public StoredValue withValue(byte[] newValue, long newCas) {
            return new StoredValue(newValue, flags, newCas, expireAt, true);
        }

        public StoredValue withMeta(byte[] newValue, int newFlags, long newCas, long newExpireAt) {
            return new StoredValue(newValue, newFlags, newCas, newExpireAt, true);
        }

        public StoredValue withExpireAt(long newExpireAt, long newCas) {
            return new StoredValue(value, flags, newCas, newExpireAt, true);
        }
    }
}
