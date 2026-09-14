package com.cancache.perf;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

record Config(String profile, String host, int port, int workers, int payloadSize, int keysPerWorker,
              int readPercent, double warmupSeconds, double durationSeconds, long targetBytes,
              int reconnectEvery, int ttlSeconds, int connectTimeoutMillis, int readTimeoutMillis,
              double reportSeconds, double maxErrorRate, double maxP95Millis, double maxP99Millis,
              double minOpsPerSecond, Path resultFile) {
    private static final Set<String> OPTIONS = Set.of("profile", "host", "port", "workers", "value-size", "keys",
            "read-percent", "warmup", "duration", "target-gb", "reconnect-every", "ttl", "connect-timeout-ms",
            "read-timeout-ms", "report-interval", "max-error-rate", "max-p95-ms", "max-p99-ms", "min-ops", "result");

    static Config parse(String... args) {
        Map<String, String> options = new HashMap<>();
        for (int i = 0; i < args.length; i++) {
            if (!args[i].startsWith("--") || !OPTIONS.contains(args[i].substring(2)))
                throw new IllegalArgumentException("Unknown option: " + args[i]);
            String name = args[i].substring(2);
            if (++i == args.length || args[i].startsWith("--"))
                throw new IllegalArgumentException("Missing value for --" + name);
            options.put(name, args[i]);
        }
        String profile = options.getOrDefault("profile", "small");
        int[] defaults = switch (profile) {
            // workers, payload bytes, keys/worker, read %, warmup seconds, duration seconds
            case "small" -> new int[]{4, 1024, 16, 50, 3, 15};
            case "medium" -> new int[]{8, 4096, 16, 70, 10, 60};
            case "large" -> new int[]{16, 65536, 8, 50, 10, 120};
            case "xl" -> new int[]{32, 262144, 4, 50, 15, 300};
            case "heavy" -> new int[]{16, 262144, 4, 50, 5, 300};
            default -> throw new IllegalArgumentException("Unknown profile: " + profile);
        };
        String host = options.getOrDefault("host", "127.0.0.1");
        if (host.isBlank()) throw new IllegalArgumentException("--host must not be blank");
        double targetGb = number(options, "target-gb", profile.equals("heavy") ? 5 : 0, 0, 1_000_000);
        int readPercent = integer(options, "read-percent", defaults[3], 0, 100);
        if (targetGb > 0 && readPercent == 100)
            throw new IllegalArgumentException("A write target requires --read-percent below 100");
        return new Config(profile, host,
                integer(options, "port", 11211, 1, 65535), integer(options, "workers", defaults[0], 1, 1024),
                integer(options, "value-size", defaults[1], 64, 1048576),
                integer(options, "keys", defaults[2], 1, 1_000_000), readPercent,
                number(options, "warmup", defaults[4], 0, 86400),
                number(options, "duration", defaults[5], 0.01, 86400), (long) Math.ceil(targetGb * 1_000_000_000L),
                integer(options, "reconnect-every", 100, 0, Integer.MAX_VALUE),
                integer(options, "ttl", 600, 1, 2592000),
                integer(options, "connect-timeout-ms", 2000, 1, 60000),
                integer(options, "read-timeout-ms", 5000, 1, 60000),
                number(options, "report-interval", 1, 0.1, 3600),
                number(options, "max-error-rate", 0, 0, 1),
                number(options, "max-p95-ms", 0, 0, 3_600_000),
                number(options, "max-p99-ms", 0, 0, 3_600_000),
                number(options, "min-ops", 0, 0, 1_000_000_000),
                Path.of(options.getOrDefault("result", "can-cache-performance-tests/results/performance.json")));
    }

    private static int integer(Map<String, String> options, String name, int fallback, int min, int max) {
        String value = options.getOrDefault(name, Integer.toString(fallback));
        try {
            int parsed = Integer.parseInt(value);
            if (parsed >= min && parsed <= max) return parsed;
        } catch (NumberFormatException ignored) { }
        throw new IllegalArgumentException("--" + name + " must be an integer in [" + min + ", " + max + "]");
    }

    private static double number(Map<String, String> options, String name, double fallback, double min, double max) {
        String value = options.getOrDefault(name, Double.toString(fallback));
        try {
            double parsed = Double.parseDouble(value);
            if (Double.isFinite(parsed) && parsed >= min && parsed <= max) return parsed;
        } catch (NumberFormatException ignored) { }
        throw new IllegalArgumentException("--" + name + " must be finite and in [" + min + ", " + max + "]");
    }

    static String usage() {
        return """
                Usage: run-local.sh [small|medium|large|xl|heavy] [-- OPTIONS]
                  --host HOST --port PORT       Agent address (127.0.0.1:11211)
                  --workers N --value-size N    Concurrent clients and SET value bytes (64..1048576)
                  --keys N --read-percent N     Reused keys per client; read percentage (0..100)
                  --duration SECONDS --warmup SECONDS
                  --target-gb GB                Successful SET payload target in decimal GB; 0 = unpaced
                  --reconnect-every N          New TCP connection every N requests; 0 = persistent
                  --ttl SECONDS                Relative TTL (default 600); use longer than entire run
                  --connect-timeout-ms N --read-timeout-ms N
                  --max-error-rate FRACTION    Allowed failed measured requests (default 0)
                  --max-p95-ms N --max-p99-ms N --min-ops N (0 disables each gate)
                  --report-interval SECONDS --result PATH
                Heavy: 5 GB SET payload in 300 measured seconds, plus 5 seconds warmup and preparation.
                Targets pace writes; reads and replication add traffic. Misses/mismatches are failures.
                Exit: 0 = all gates passed, 1 = failed run, 2 = invalid arguments.
                """;
    }
}
