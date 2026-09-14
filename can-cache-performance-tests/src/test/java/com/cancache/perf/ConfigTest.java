package com.cancache.perf;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class ConfigTest {
    @Test void heavyMeansFiveDecimalGigabytesInFiveMeasuredMinutesWithBoundedKeys() {
        Config config = Config.parse("--profile", "heavy");
        assertEquals(5_000_000_000L, config.targetBytes());
        assertEquals(300, config.durationSeconds());
        assertEquals(16_777_216L, (long) config.workers() * config.keysPerWorker() * config.payloadSize());
        assertEquals(50, config.readPercent());
    }

    @Test void rejectsInvalidAndNonfiniteOptionsInsteadOfFallingBackSilently() {
        for (String[] args : new String[][]{{"--duration", "NaN"}, {"--duration", "Infinity"}, {"--workers", "0"},
                {"--read-percent", "101"}, {"--duration", "0"}, {"--value-size", "1048577"},
                {"--target-gb", "1", "--read-percent", "100"}, {"--max-error-rate", "1.1"},
                {"--profile", "typo"}, {"--unknown", "1"}, {"--duration"}, {"--workers", "1.5"}})
            assertThrows(IllegalArgumentException.class, () -> Config.parse(args));
    }

    @Test void lastCliValueWinsAndSmallDurationAndReadOnlyRunsAreAllowed() {
        Config config = Config.parse("--duration", "15", "--duration", "0.02", "--warmup", "0", "--read-percent", "100");
        assertEquals(.02, config.durationSeconds());
        assertEquals(100, config.readPercent());
    }
}
