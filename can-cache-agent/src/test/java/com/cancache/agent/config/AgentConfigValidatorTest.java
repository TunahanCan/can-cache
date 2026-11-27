package com.cancache.agent.config;

import io.quarkus.runtime.configuration.DurationConverter;
import io.smallrye.config.SmallRyeConfigBuilder;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AgentConfigValidatorTest {

    @Test
    void enabledDiscoveryRejectsABlankDnsNameInsteadOfSilentlyDisablingIt() {
        var validator = validator(Map.of(
                "agent.discovery.enabled", "true",
                "agent.discovery.dns", " "));
        var failure = assertThrows(IllegalArgumentException.class, validator::validate);
        assertTrue(failure.getMessage().contains("agent.discovery.dns"));
    }

    @Test
    void enabledDiscoveryRejectsAnIntervalThatCannotScheduleItsTimer() {
        for (String interval : new String[]{"PT0S", "-1s", "PT0.0005S"}) {
            var validator = validator(Map.of(
                    "agent.discovery.enabled", "true",
                    "agent.discovery.interval", interval));

            var failure = assertThrows(IllegalArgumentException.class, validator::validate);
            assertTrue(failure.getMessage().contains("agent.discovery.interval"));
        }
    }

    @Test
    void disabledDiscoveryDoesNotRequireATimerInterval() {
        var validator = validator(Map.of("agent.discovery.interval", "PT0S"));
        assertDoesNotThrow(validator::validate);
    }

    @Test
    void publicRegistrationRequiresATokenBeforeItCanStart() {
        var validator = validator(Map.of("agent.registration.host", "0.0.0.0"));
        var failure = assertThrows(IllegalArgumentException.class, validator::validate);
        assertTrue(failure.getMessage().contains("agent.registration.token"));
    }

    @Test
    void registrationAcceptsLoopbackWithoutATokenAndPublicBindWithAToken() {
        assertDoesNotThrow(validator(Map.of())::validate);
        assertDoesNotThrow(validator(Map.of(
                "agent.registration.host", "0.0.0.0",
                "agent.registration.token", "shared-secret"))::validate);
    }

    @Test
    void registrationRejectsTokensThatCannotBeSentByTheLineProtocol() {
        for (String token : new String[]{"two tokens", "şifre", "x".repeat(129)}) {
            var validator = validator(Map.of("agent.registration.token", token));
            var failure = assertThrows(IllegalArgumentException.class, validator::validate);
            assertTrue(failure.getMessage().contains("agent.registration.token"));
        }
    }

    private static AgentConfigValidator validator(Map<String, String> overrides) {
        AgentConfigValidator validator = new AgentConfigValidator();
        validator.config = new SmallRyeConfigBuilder()
                .withMapping(AgentConfig.class)
                .withConverter(Duration.class, 100, new DurationConverter())
                .withDefaultValue("agent.discovery.dns", "cache.internal")
                .withDefaultValues(overrides)
                .build().getConfigMapping(AgentConfig.class);
        return validator;
    }
}
