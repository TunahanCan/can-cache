package com.cancache.agent.net.protocol;

import com.cancache.agent.cluster.ClusterClient;
import com.cancache.agent.cluster.handoff.HandoffRejectedException;
import com.cancache.agent.constants.CanCachedProtocol;
import com.cancache.agent.core.StoredValueCodec;
import io.vertx.core.buffer.Buffer;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/**
 * Text protocol commands and cache operations, independent of TCP connections.
 * Register new commands in {@link #createCommandRegistry()} without changing the transport.
 */
public final class CacheCommandProcessor
{
    private static final byte[] CRLF = new byte[]{'\r', '\n'};
    private static final long THIRTY_DAYS_SECONDS = 60L * 60L * 24L * 30L;
    private static final BigInteger MAX_UNSIGNED_64 = BigInteger.ONE.shiftLeft(64).subtract(BigInteger.ONE);
    private final ClusterClient clusterClient;
    private final int maxItemSize;
    private final int maxCasRetries;
    private final CommandRegistry commands;

    private static final java.security.SecureRandom CAS_RANDOM = new java.security.SecureRandom();
    private final AtomicLong cmdGet = new AtomicLong();
    private final AtomicLong cmdSet = new AtomicLong();
    private final AtomicLong cmdTouch = new AtomicLong();
    private final AtomicLong cmdFlush = new AtomicLong();
    private final AtomicLong getHits = new AtomicLong();
    private final AtomicLong getMisses = new AtomicLong();
    private final AtomicLong totalItems = new AtomicLong();
    private final AtomicLong currItems = new AtomicLong();
    private final AtomicLong currConnections = new AtomicLong();
    private final AtomicLong totalConnections = new AtomicLong();
    private final AtomicLong flushDeadlineMillis = new AtomicLong(0L);
    private final long startTime = System.currentTimeMillis();

    public CacheCommandProcessor(ClusterClient clusterClient, int maxItemSize, int maxCasRetries)
    {
        this.clusterClient = Objects.requireNonNull(clusterClient, "clusterClient");
        this.maxItemSize = Math.min(Integer.MAX_VALUE - CRLF.length, Math.max(1, maxItemSize));
        this.maxCasRetries = Math.max(1, maxCasRetries);
        this.commands = createCommandRegistry();
    }

    public void connectionOpened()
    {
        currConnections.incrementAndGet();
        totalConnections.incrementAndGet();
    }

    public void connectionClosed()
    {
        currConnections.decrementAndGet();
    }

    public void itemRemoved()
    {
        decrementCurrItems();
    }

    public CommandAction parseCommand(String line)
    {
        return commands.parse(line);
    }

    private CommandRegistry createCommandRegistry()
    {
        var registry = CommandRegistry.builder(parts -> new ImmediateCommand(() -> {
            maybeApplyDelayedFlush();
            return parts[0].isEmpty() ? CommandResult.continueWithoutResponse()
                    : handleSimpleLine(CanCachedProtocol.ERROR);
        }));
        registerStorage(registry, CanCachedProtocol.SET, this::storeSet);
        registerStorage(registry, CanCachedProtocol.ADD, this::storeAdd);
        registerStorage(registry, CanCachedProtocol.REPLACE, this::storeReplace);
        registerStorage(registry, CanCachedProtocol.APPEND, (pending, value, existing) ->
                storeConcatenation(pending, value, existing, false));
        registerStorage(registry, CanCachedProtocol.PREPEND, (pending, value, existing) ->
                storeConcatenation(pending, value, existing, true));
        registerStorage(registry, CanCachedProtocol.CAS, this::storeCas);
        registry.register(CanCachedProtocol.GET, parts -> new ImmediateCommand(() -> handleGet(parts, false)));
        registry.register(CanCachedProtocol.GETS, parts -> new ImmediateCommand(() -> handleGet(parts, true)));
        registry.register(CanCachedProtocol.DELETE, parts -> mutationCommand(parts, () -> handleDelete(parts)));
        registry.register(CanCachedProtocol.INCR, parts -> mutationCommand(parts, () -> handleIncrDecr(parts, true)));
        registry.register(CanCachedProtocol.DECR, parts -> mutationCommand(parts, () -> handleIncrDecr(parts, false)));
        registry.register(CanCachedProtocol.TOUCH, parts -> mutationCommand(parts, () -> handleTouch(parts)));
        registry.register(CanCachedProtocol.FLUSH_ALL, parts -> new ImmediateCommand(() -> handleFlushAll(parts)));
        registry.register(CanCachedProtocol.STATS, parts -> new ImmediateCommand(this::handleStats));
        registry.register(CanCachedProtocol.VERSION, parts -> new ImmediateCommand(this::handleVersion));
        registry.register(CanCachedProtocol.QUIT, parts -> new ImmediateCommand(() -> {
            maybeApplyDelayedFlush();
            return CommandResult.terminate();
        }));
        return registry.build();
    }

    private void registerStorage(CommandRegistry.Builder registry, String name, StorageOperation operation)
    {
        registry.register(name, parts -> prepareStorageCommand(name, parts, operation));
    }

    private ImmediateCommand mutationCommand(String[] parts, Supplier<CommandResult> operation)
    {
        boolean noreply = "noreply".equalsIgnoreCase(parts[parts.length - 1]);
        return new ImmediateCommand(() -> withHandoffResponse(noreply, operation));
    }

    private CommandResult withHandoffResponse(boolean noreply, Supplier<CommandResult> operation)
    {
        try {
            return operation.get();
        } catch (HandoffRejectedException e) {
            return noreply ? CommandResult.continueWithoutResponse()
                    : handleSimpleLine("SERVER_ERROR hinted handoff capacity exceeded");
        }
    }

    @FunctionalInterface
    private interface StorageOperation
    {
        String store(PendingStorageCommand pending, byte[] value, StoredValueCodec.StoredValue existing);
    }

    private CommandAction prepareStorageCommand(String command, String[] parts, StorageOperation operation)
    {
        boolean isCas = CanCachedProtocol.CAS.equals(command);
        int minParts = isCas ? 6 : 5;
        if (parts.length < minParts) {
            return new ImmediateCommand(() -> {
                maybeApplyDelayedFlush();
                return handleSimpleLine("CLIENT_ERROR bad command line format");
            });
        }

        int flags;
        long exptime;
        long bytes;
        long casUnique = 0L;
        try {
            flags = Integer.parseInt(parts[2]);
            exptime = Long.parseLong(parts[3]);
            bytes = Long.parseLong(parts[4]);
            if (isCas) {
                casUnique = Long.parseUnsignedLong(parts[5]);
            }
        } catch (NumberFormatException e) {
            return new ImmediateCommand(() -> {
                maybeApplyDelayedFlush();
                return handleSimpleLine("CLIENT_ERROR numeric value expected");
            });
        }

        int noreplyIndex = isCas ? 6 : 5;
        boolean noreply = false;
        if (parts.length > noreplyIndex) {
            if (parts.length == noreplyIndex + 1 && "noreply".equalsIgnoreCase(parts[noreplyIndex])) {
                noreply = true;
            } else {
                return new ImmediateCommand(() -> {
                    maybeApplyDelayedFlush();
                    return handleSimpleLine("CLIENT_ERROR invalid arguments");
                });
            }
        }

        if (bytes < 0 || bytes > maxItemSize) {
            return new ImmediateCommand(() -> {
                maybeApplyDelayedFlush();
                return handleSimpleLine("CLIENT_ERROR bad data chunk");
            });
        }

        Duration ttl = parseExpiration(exptime);
        var pending = new PendingStorageCommand(command, parts[1], flags, ttl, (int) bytes, noreply, isCas, casUnique);
        return new StorageCommand(pending, payload -> withHandoffResponse(pending.noreply(),
                () -> handleStoragePayload(pending, payload, operation)));
    }

    private CommandResult handleStoragePayload(PendingStorageCommand pending, Buffer payload, StorageOperation operation)
    {
        maybeApplyDelayedFlush();
        if (payload.length() != pending.totalLength()
                || payload.getByte(pending.bytes()) != '\r'
                || payload.getByte(pending.bytes() + 1) != '\n') {
            return handleSimpleLine("CLIENT_ERROR bad data chunk");
        }
        byte[] value = payload.getBytes(0, pending.bytes());
        cmdSet.incrementAndGet();
        String response = operation.store(pending, value, getEntry(pending.key()));
        return pending.noreply() ? CommandResult.continueWithoutResponse() : handleSimpleLine(response);
    }

    private String storeSet(PendingStorageCommand pending, byte[] value, StoredValueCodec.StoredValue existing)
    {
        if (!storeEntry(pending.key(), newEntry(pending, value), pending.ttl())) {
            return "NOT_STORED";
        }
        if (existing == null) {
            incrementItems();
        }
        return "STORED";
    }

    private String storeAdd(PendingStorageCommand pending, byte[] value, StoredValueCodec.StoredValue existing)
    {
        if (!clusterClient.add(pending.key(), StoredValueCodec.encode(newEntry(pending, value)), pending.ttl())) {
            return "NOT_STORED";
        }
        incrementItems();
        return "STORED";
    }

    private String storeReplace(PendingStorageCommand pending, byte[] value, StoredValueCodec.StoredValue existing)
    {
        StoredValueCodec.StoredValue current = existing;
        for (int attempt = 0; attempt < maxCasRetries; attempt++) {
            if (current == null) {
                return "NOT_STORED";
            }
            var candidate = newEntry(pending, value);
            if (clusterClient.compareAndSwap(pending.key(), StoredValueCodec.encode(candidate), current.cas(), pending.ttl())) {
                return "STORED";
            }
            current = getEntry(pending.key());
        }
        return "SERVER_ERROR cas conflict";
    }

    private String storeConcatenation(PendingStorageCommand pending, byte[] value,
                                      StoredValueCodec.StoredValue existing, boolean prepend)
    {
        return switch (appendOrPrepend(pending.key(), existing, value, prepend)) {
            case SUCCESS -> "STORED";
            case NOT_FOUND -> "NOT_STORED";
            case TOO_LARGE -> "SERVER_ERROR object too large";
            case CONFLICT -> "SERVER_ERROR cas conflict";
        };
    }

    private String storeCas(PendingStorageCommand pending, byte[] value, StoredValueCodec.StoredValue existing)
    {
        if (existing == null) {
            return "NOT_FOUND";
        }
        if (existing.cas() != pending.casUnique()) {
            return "EXISTS";
        }
        var candidate = newEntry(pending, value);
        if (!clusterClient.compareAndSwap(pending.key(), StoredValueCodec.encode(candidate), pending.casUnique(), pending.ttl())) {
            return getEntry(pending.key()) == null ? "NOT_FOUND" : "EXISTS";
        }
        return "STORED";
    }

    private StoredValueCodec.StoredValue newEntry(PendingStorageCommand pending, byte[] value)
    {
        return new StoredValueCodec.StoredValue(value, pending.flags(), nextCas(), computeExpireAt(pending.ttl()));
    }

    private CasUpdateStatus appendOrPrepend(String key,
                                            StoredValueCodec.StoredValue snapshot,
                                            byte[] addition,
                                            boolean prepend)
    {
        StoredValueCodec.StoredValue current = snapshot;
        for (int attempt = 0; attempt < maxCasRetries; attempt++) {
            if (current == null) {
                return CasUpdateStatus.NOT_FOUND;
            }
            if ((long) current.value().length + addition.length > maxItemSize) {
                return CasUpdateStatus.TOO_LARGE;
            }
            byte[] combined = new byte[current.value().length + addition.length];
            if (prepend) {
                System.arraycopy(addition, 0, combined, 0, addition.length);
                System.arraycopy(current.value(), 0, combined, addition.length, current.value().length);
            } else {
                System.arraycopy(current.value(), 0, combined, 0, current.value().length);
                System.arraycopy(addition, 0, combined, current.value().length, addition.length);
            }
            StoredValueCodec.StoredValue candidate = new StoredValueCodec.StoredValue(combined, current.flags(), nextCas(), current.expireAt());
            Duration ttl = ttlFromExpireAt(current.expireAt());
            if (clusterClient.compareAndSwap(key, StoredValueCodec.encode(candidate), current.cas(), ttl)) {
                return CasUpdateStatus.SUCCESS;
            }
            current = getEntry(key);
        }
        return CasUpdateStatus.CONFLICT;
    }

    private CommandResult handleGet(String[] parts, boolean includeCas)
    {
        maybeApplyDelayedFlush();
        if (parts.length < 2) {
            return handleSimpleLine("CLIENT_ERROR bad command line format");
        }
        cmdGet.incrementAndGet();
        long now = System.currentTimeMillis();
        Buffer response = Buffer.buffer();
        for (int i = 1; i < parts.length; i++) {
            String key = parts[i];
            StoredValueCodec.StoredValue entry = getEntry(key);
            if (entry == null || entry.expired(now)) {
                getMisses.incrementAndGet();
                continue;
            }
            getHits.incrementAndGet();
            String header = includeCas
                    ? String.format(Locale.ROOT, "VALUE %s %d %d %d", key, entry.flags(), entry.value().length, entry.cas())
                    : String.format(Locale.ROOT, "VALUE %s %d %d", key, entry.flags(), entry.value().length);
            writeLine(response, header);
            response.appendBytes(entry.value());
            response.appendBytes(CRLF);
        }
        writeLine(response, "END");
        return CommandResult.continueWith(response);
    }

    private CommandResult handleDelete(String[] parts)
    {
        maybeApplyDelayedFlush();
        if (parts.length < 2) {
            return handleSimpleLine("CLIENT_ERROR bad command line format");
        }
        boolean noreply = parts.length == 3 && "noreply".equalsIgnoreCase(parts[2]);
        if (parts.length > 3 || (parts.length == 3 && !noreply)) {
            return handleSimpleLine("CLIENT_ERROR invalid arguments");
        }
        boolean removed = clusterClient.delete(parts[1]);
        if (removed) {
            decrementCurrItems();
        }
        if (noreply) {
            return CommandResult.continueWithoutResponse();
        }
        return handleSimpleLine(removed ? "DELETED" : "NOT_FOUND");
    }

    private CommandResult handleIncrDecr(String[] parts, boolean increment)
    {
        maybeApplyDelayedFlush();
        if (parts.length < 3) {
            return handleSimpleLine("CLIENT_ERROR bad command line format");
        }
        boolean noreply = parts.length == 4 && "noreply".equalsIgnoreCase(parts[3]);
        if (parts.length > 4 || (parts.length == 4 && !noreply)) {
            return handleSimpleLine("CLIENT_ERROR invalid arguments");
        }
        BigInteger delta;
        try {
            delta = new BigInteger(parts[2]);
            if (delta.signum() < 0 || delta.bitLength() > 64) {
                throw new NumberFormatException();
            }
        } catch (NumberFormatException e) {
            return handleSimpleLine("CLIENT_ERROR invalid numeric delta");
        }

        String key = parts[1];
        StoredValueCodec.StoredValue current = getEntry(key);
        for (int attempt = 0; attempt < maxCasRetries; attempt++)
        {
            if (current == null) {
                return noreply ? CommandResult.continueWithoutResponse() : handleSimpleLine("NOT_FOUND");
            }
            String currentValue = new String(current.value(), StandardCharsets.US_ASCII);
            if (currentValue.isEmpty() || !currentValue.chars().allMatch(Character::isDigit)) {
                return noreply ? CommandResult.continueWithoutResponse()
                        : handleSimpleLine("CLIENT_ERROR cannot increment or decrement non-numeric value");
            }
            BigInteger numeric = new BigInteger(currentValue);
            if (numeric.bitLength() > 64) {
                return noreply ? CommandResult.continueWithoutResponse()
                        : handleSimpleLine("CLIENT_ERROR cannot increment or decrement non-numeric value");
            }
            BigInteger updated = increment ? numeric.add(delta).and(MAX_UNSIGNED_64) : numeric.subtract(delta);
            if (updated.signum() < 0) {
                updated = BigInteger.ZERO;
            }
            byte[] newValue = updated.toString().getBytes(StandardCharsets.US_ASCII);
            if (newValue.length > maxItemSize) {
                return noreply ? CommandResult.continueWithoutResponse() : handleSimpleLine("SERVER_ERROR object too large");
            }
            StoredValueCodec.StoredValue candidate = new StoredValueCodec.StoredValue(newValue, current.flags(), nextCas(), current.expireAt());
            Duration ttl = ttlFromExpireAt(current.expireAt());
            if (clusterClient.compareAndSwap(key, StoredValueCodec.encode(candidate), current.cas(), ttl)) {
                return noreply ? CommandResult.continueWithoutResponse() : CommandResult.continueWith(lineBuffer(updated.toString()));
            }
            current = getEntry(key);
        }
        return noreply ? CommandResult.continueWithoutResponse() : handleSimpleLine("SERVER_ERROR cas conflict");
    }

    private CommandResult handleTouch(String[] parts)
    {
        maybeApplyDelayedFlush();
        if (parts.length < 3) {
            return handleSimpleLine("CLIENT_ERROR bad command line format");
        }
        boolean noreply = parts.length == 4 && "noreply".equalsIgnoreCase(parts[3]);
        if (parts.length > 4 || (parts.length == 4 && !noreply)) {
            return handleSimpleLine("CLIENT_ERROR invalid arguments");
        }
        long exptime;
        try {
            exptime = Long.parseLong(parts[2]);
        } catch (NumberFormatException e) {
            return handleSimpleLine("CLIENT_ERROR numeric value expected");
        }
        Duration ttl = parseExpiration(exptime);
        if (Duration.ZERO.equals(ttl)) {
            if (clusterClient.delete(parts[1])) {
                decrementCurrItems();
                return noreply ? CommandResult.continueWithoutResponse() : handleSimpleLine("TOUCHED");
            }
            return noreply ? CommandResult.continueWithoutResponse() : handleSimpleLine("NOT_FOUND");
        }
        StoredValueCodec.StoredValue current = getEntry(parts[1]);
        for (int attempt = 0; attempt < maxCasRetries; attempt++) {
            if (current == null) {
                return noreply ? CommandResult.continueWithoutResponse() : handleSimpleLine("NOT_FOUND");
            }
            long expireAt = computeExpireAt(ttl);
            StoredValueCodec.StoredValue candidate = new StoredValueCodec.StoredValue(current.value(), current.flags(), current.cas(), expireAt);
            Duration effectiveTtl = ttl;
            if (effectiveTtl == null) {
                effectiveTtl = ttlFromExpireAt(expireAt);
            }
            if (clusterClient.compareAndSwap(parts[1], StoredValueCodec.encode(candidate), current.cas(), effectiveTtl)) {
                cmdTouch.incrementAndGet();
                return noreply ? CommandResult.continueWithoutResponse() : handleSimpleLine("TOUCHED");
            }
            current = getEntry(parts[1]);
        }
        return noreply ? CommandResult.continueWithoutResponse() : handleSimpleLine("SERVER_ERROR cas conflict");
    }

    private CommandResult handleFlushAll(String[] parts)
    {
        maybeApplyDelayedFlush();
        boolean noreply = false;
        long delaySeconds = 0L;
        if (parts.length == 2) {
            if ("noreply".equalsIgnoreCase(parts[1])) {
                noreply = true;
            } else {
                Long parsed = parseNonNegativeLong(parts[1]);
                if (parsed == null) {
                    return handleSimpleLine("CLIENT_ERROR numeric value expected");
                }
                delaySeconds = parsed;
            }
        } else if (parts.length == 3) {
            Long parsed = parseNonNegativeLong(parts[1]);
            if (parsed == null) {
                return handleSimpleLine("CLIENT_ERROR numeric value expected");
            }
            delaySeconds = parsed;
            if (!"noreply".equalsIgnoreCase(parts[2])) {
                return handleSimpleLine("CLIENT_ERROR invalid arguments");
            }
            noreply = true;
        } else if (parts.length > 3) {
            return handleSimpleLine("CLIENT_ERROR invalid arguments");
        }

        cmdFlush.incrementAndGet();
        if (delaySeconds <= 0L) {
            clusterClient.clear();
            currItems.set(0L);
            flushDeadlineMillis.set(0L);
        } else {
            long deadline = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(delaySeconds);
            flushDeadlineMillis.set(deadline);
        }

        return noreply ? CommandResult.continueWithoutResponse() : handleSimpleLine("OK");
    }

    private Long parseNonNegativeLong(String value)
    {
        try {
            long parsed = Long.parseLong(value);
            if (parsed < 0) {
                throw new NumberFormatException();
            }
            return parsed;
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private CommandResult handleStats()
    {
        maybeApplyDelayedFlush();
        long now = System.currentTimeMillis();
        Buffer out = Buffer.buffer();
        writeStat(out, "pid", ProcessHandle.current().pid());
        writeStat(out, "uptime", (now - startTime) / 1000);
        writeStat(out, "time", now / 1000);
        writeStat(out, "version", getVersion());
        writeStat(out, "curr_connections", currConnections.get());
        writeStat(out, "total_connections", totalConnections.get());
        writeStat(out, "cmd_get", cmdGet.get());
        writeStat(out, "cmd_set", cmdSet.get());
        writeStat(out, "cmd_touch", cmdTouch.get());
        writeStat(out, "cmd_flush", cmdFlush.get());
        writeStat(out, "get_hits", getHits.get());
        writeStat(out, "get_misses", getMisses.get());
        writeStat(out, "curr_items", currItems.get());
        writeStat(out, "total_items", totalItems.get());
        writeLine(out, "END");
        return CommandResult.continueWith(out);
    }

    private CommandResult handleVersion()
    {
        maybeApplyDelayedFlush();
        return handleSimpleLine("VERSION " + getVersion());
    }

    private CommandResult handleSimpleLine(String line)
    {
        return CommandResult.continueWith(lineBuffer(line));
    }

    private void maybeApplyDelayedFlush()
    {
        long deadline = flushDeadlineMillis.get();
        if (deadline <= 0L) {
            return;
        }
        if (System.currentTimeMillis() >= deadline && flushDeadlineMillis.compareAndSet(deadline, 0L)) {
            clusterClient.clear();
            currItems.set(0L);
        }
    }

    private StoredValueCodec.StoredValue getEntry(String key)
    {
        String encoded = clusterClient.get(key);
        if (encoded == null) {
            return null;
        }
        StoredValueCodec.StoredValue entry = StoredValueCodec.decode(encoded);
        long now = System.currentTimeMillis();
        if (entry.expired(now)) return null;
        return entry;
    }

    private boolean storeEntry(String key, StoredValueCodec.StoredValue entry, Duration ttl)
    {
        Duration effectiveTtl = ttl;
        if (effectiveTtl == null) {
            effectiveTtl = ttlFromExpireAt(entry.expireAt());
        }
        return clusterClient.set(key, StoredValueCodec.encode(entry), effectiveTtl);
    }

    private long nextCas()
    {
        long token;
        do { token = CAS_RANDOM.nextLong() & Long.MAX_VALUE; } while (token == 0);
        return token;
    }

    private long computeExpireAt(Duration ttl)
    {
        if (ttl == null || ttl.isZero() || ttl.isNegative()) {
            return 0L;
        }
        long now = System.currentTimeMillis();
        long millis = ttl.toMillis();
        long expireAt = now + millis;
        if (expireAt <= 0L) {
            return Long.MAX_VALUE;
        }
        return expireAt;
    }

    private Duration ttlFromExpireAt(long expireAt)
    {
        if (expireAt <= 0L || expireAt == Long.MAX_VALUE) {
            return null;
        }
        long remaining = expireAt - System.currentTimeMillis();
        if (remaining <= 0L) {
            return Duration.ZERO;
        }
        return Duration.ofMillis(remaining);
    }

    private enum CasUpdateStatus
    {
        SUCCESS,
        NOT_FOUND,
        CONFLICT,
        TOO_LARGE
    }

    private void incrementItems()
    {
        currItems.incrementAndGet();
        totalItems.incrementAndGet();
    }

    private void decrementCurrItems()
    {
        currItems.updateAndGet(prev -> Math.max(0L, prev - 1L));
    }

    private Duration parseExpiration(long exptime)
    {
        if (exptime < 0) {
            return Duration.ZERO;
        }
        if (exptime == 0) {
            return null;
        }
        if (exptime > THIRTY_DAYS_SECONDS) {
            long now = Instant.now().getEpochSecond();
            long delta = exptime - now;
            if (delta <= 0) {
                return Duration.ZERO;
            }
            return Duration.ofSeconds(delta);
        }
        return Duration.ofSeconds(exptime);
    }

    private void writeLine(Buffer buffer, String line)
    {
        buffer.appendString(line, StandardCharsets.US_ASCII.name());
        buffer.appendBytes(CRLF);
    }

    private Buffer lineBuffer(String line)
    {
        Buffer buffer = Buffer.buffer(line.length() + CRLF.length);
        writeLine(buffer, line);
        return buffer;
    }

    private void writeStat(Buffer out, String name, Object value)
    {
        writeLine(out, "STAT " + name + " " + value);
    }

    private String getVersion()
    {
        Package pkg = CacheCommandProcessor.class.getPackage();
        if (pkg != null && pkg.getImplementationVersion() != null) {
            return pkg.getImplementationVersion();
        }
        return "0.0.1";
    }

}
