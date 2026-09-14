package com.cancache.agent.net.protocol;

import io.vertx.core.buffer.Buffer;
import java.util.Objects;
import java.util.function.Function;

/**
 * İstemciden gövde verisi bekleyen komutları temsil eder.
 */
public final class StorageCommand implements CommandAction
{
    private final PendingStorageCommand pending;
    private final Function<Buffer, CommandResult> executor;

    public StorageCommand(PendingStorageCommand pending, Function<Buffer, CommandResult> executor)
    {
        this.pending = Objects.requireNonNull(pending, "pending");
        this.executor = Objects.requireNonNull(executor, "executor");
    }

    public PendingStorageCommand pending()
    {
        return pending;
    }

    public CommandResult execute(Buffer payload)
    {
        return executor.apply(payload);
    }
}
