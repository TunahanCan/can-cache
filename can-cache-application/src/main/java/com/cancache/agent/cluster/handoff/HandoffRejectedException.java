package com.cancache.agent.cluster.handoff;

/** Replication admission could not retain the write; callers must not acknowledge it as successful. */
public final class HandoffRejectedException extends IllegalStateException {
    private final String reason;

    public HandoffRejectedException(String reason) {
        super("Hinted handoff admission rejected: " + reason);
        this.reason = reason;
    }

    public String reason() {
        return reason;
    }
}
