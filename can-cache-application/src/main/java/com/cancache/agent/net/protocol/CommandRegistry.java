package com.cancache.agent.net.protocol;

import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

/** Immutable command dispatch table, safe to share across connections. */
public final class CommandRegistry
{
    private final Map<String, Function<String[], CommandAction>> handlers;
    private final Function<String[], CommandAction> fallback;

    private CommandRegistry(Builder builder)
    {
        handlers = Map.copyOf(builder.handlers);
        fallback = builder.fallback;
    }

    public static Builder builder(Function<String[], CommandAction> fallback)
    {
        return new Builder(fallback);
    }

    public CommandAction parse(String line)
    {
        String[] parts = Objects.requireNonNull(line, "line").trim().split("\\s+");
        parts[0] = parts[0].toLowerCase(Locale.ROOT);
        return handlers.getOrDefault(parts[0], fallback).apply(parts);
    }

    public static final class Builder
    {
        private final Map<String, Function<String[], CommandAction>> handlers = new LinkedHashMap<>();
        private final Function<String[], CommandAction> fallback;

        private Builder(Function<String[], CommandAction> fallback)
        {
            this.fallback = Objects.requireNonNull(fallback, "fallback");
        }

        public Builder register(String name, Function<String[], CommandAction> handler)
        {
            Objects.requireNonNull(name, "name");
            Objects.requireNonNull(handler, "handler");
            if (name.isBlank() || name.chars().anyMatch(Character::isWhitespace)) {
                throw new IllegalArgumentException("Command name must be a single nonempty token");
            }
            String normalized = name.toLowerCase(Locale.ROOT);
            if (handlers.putIfAbsent(normalized, handler) != null) {
                throw new IllegalArgumentException("Command already registered: " + normalized);
            }
            return this;
        }

        public CommandRegistry build()
        {
            return new CommandRegistry(this);
        }
    }
}
