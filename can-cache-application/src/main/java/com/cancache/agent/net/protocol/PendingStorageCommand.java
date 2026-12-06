package com.cancache.agent.net.protocol;

/**
 * İstemciden okunacak gövde verisini tanımlar.
 */
public record PendingStorageCommand(String command,
                                    String key,
                                    int flags,
                                    long expirationSeconds,
                                    int bytes,
                                    boolean noreply,
                                    boolean isCas,
                                    long casUnique)
{
    private static final int CRLF_LENGTH = 2;

    public int totalLength()
    {
        return bytes + CRLF_LENGTH;
    }
}
