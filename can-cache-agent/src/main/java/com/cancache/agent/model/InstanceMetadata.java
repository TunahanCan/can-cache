package com.cancache.agent.model;

/** Optional endpoints advertised by a cache process, never inferred from its cache port. */
public record InstanceMetadata(
        String nodeId,
        Integer httpPort,
        String replicationHost,
        Integer replicationPort
) {
    public InstanceMetadata {
        if (nodeId == null || nodeId.isBlank() || nodeId.length() > 128
                || nodeId.chars().anyMatch(Character::isISOControl)) {
            throw new IllegalArgumentException("Invalid node ID");
        }
        if (httpPort != null && (httpPort < 1 || httpPort > 65535)) {
            throw new IllegalArgumentException("Invalid HTTP port");
        }
        if (replicationPort != null) {
            replicationHost = UpstreamAddress.of(replicationHost, replicationPort).host();
        } else {
            replicationHost = null;
        }
    }
}
