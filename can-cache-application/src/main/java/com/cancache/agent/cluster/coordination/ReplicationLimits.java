package com.cancache.agent.cluster.coordination;

import java.io.IOException;

/** Bounds include the value metadata and both Base64 replication envelopes. */
final class ReplicationLimits {
    static final int MAX_KEY_BYTES = 64 * 1024;

    private ReplicationLimits() {
    }

    static int maxValueBytes(int maxItemSizeBytes) {
        return (int) Math.min(Integer.MAX_VALUE, 2L * Math.max(1, maxItemSizeBytes) + 4096L);
    }

    static void requireLength(int length, int maximum) throws IOException {
        if (length < 0 || length > maximum) {
            throw new IOException("Replication field length " + length + " exceeds allowed range 0.." + maximum);
        }
    }
}
