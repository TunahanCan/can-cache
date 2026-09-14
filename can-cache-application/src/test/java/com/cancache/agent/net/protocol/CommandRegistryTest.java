package com.cancache.agent.net.protocol;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class CommandRegistryTest
{
    private final ImmediateCommand fallback = new ImmediateCommand(CommandResult::continueWithoutResponse);

    @Test
    void newCommandsDispatchWithoutTransportChangesAndPreserveArguments()
    {
        var expected = new ImmediateCommand(CommandResult::terminate);
        var registry = CommandRegistry.builder(parts -> fallback)
                .register("inspect", parts -> {
                    assertArrayEquals(new String[]{"inspect", "CaseSensitiveKey"}, parts);
                    return expected;
                }).build();

        assertSame(expected, registry.parse("  InSpEcT\tCaseSensitiveKey  "));
        assertSame(fallback, registry.parse("unknown"));
        assertSame(fallback, registry.parse("  "));
    }

    @Test
    void rejectsDuplicateHandlersAndInvalidNamesBeforeServingTraffic()
    {
        var builder = CommandRegistry.builder(parts -> fallback).register("GET", parts -> fallback);
        assertThrows(IllegalArgumentException.class, () -> builder.register("get", parts -> fallback));
        assertThrows(IllegalArgumentException.class, () -> builder.register("get key", parts -> fallback));
        assertThrows(IllegalArgumentException.class, () -> builder.register(" ", parts -> fallback));
    }

    @Test
    void builtRegistryDoesNotChangeWhenBuilderIsReused()
    {
        var handler = new ImmediateCommand(CommandResult::terminate);
        var builder = CommandRegistry.builder(parts -> fallback);
        var registry = builder.build();
        builder.register("new", parts -> handler);

        assertSame(fallback, registry.parse("new"));
        assertSame(handler, builder.build().parse("new"));
    }
}
