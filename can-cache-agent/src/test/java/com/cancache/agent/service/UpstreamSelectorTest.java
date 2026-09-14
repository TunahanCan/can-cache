package com.cancache.agent.service;

import com.cancache.agent.config.AgentConfig;
import com.cancache.agent.model.NodeStats;
import com.cancache.agent.selection.LeastConnPolicy;
import com.cancache.agent.selection.RoundRobinPolicy;
import com.cancache.agent.selection.SelectionPolicy;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class UpstreamSelectorTest {

    @Test
    void shouldKeepRoundRobinPositionAcrossSelections() {
        UpstreamSelector selector = new UpstreamSelector(AgentConfig.Policy.RR,
                List.of(new LeastConnPolicy(), new RoundRobinPolicy()));
        NodeStats first = new NodeStats("cache-a:11212");
        NodeStats second = new NodeStats("cache-b:11212");
        List<NodeStats> candidates = List.of(first, second);

        assertSame(first, selector.select(candidates).orElseThrow());
        assertSame(second, selector.select(candidates).orElseThrow());
        assertTrue(selector.select(List.of()).isEmpty());
        assertSame(first, selector.select(candidates).orElseThrow());
    }

    @Test
    void shouldResolveConfiguredStrategyIndependentlyOfRegistrationOrder() {
        UpstreamSelector selector = new UpstreamSelector(AgentConfig.Policy.LEAST_CONN,
                List.of(new RoundRobinPolicy(), new LeastConnPolicy()));
        NodeStats first = new NodeStats("cache-a:11212");
        NodeStats second = new NodeStats("cache-b:11212");
        first.reservePendingConnection();

        assertSame(second, selector.select(List.of(first, second)).orElseThrow());
    }

    @Test
    void shouldUseInjectedImplementationWithoutKnowingItsConcreteClass() {
        NodeStats first = new NodeStats("cache-a:11212");
        NodeStats second = new NodeStats("cache-b:11212");
        SelectionPolicy custom = new SelectionPolicy() {
            @Override
            public AgentConfig.Policy type() {
                return AgentConfig.Policy.RR;
            }

            @Override
            public Optional<NodeStats> select(List<NodeStats> available) {
                return available.isEmpty() ? Optional.empty() : Optional.of(available.getLast());
            }
        };
        UpstreamSelector selector = new UpstreamSelector(AgentConfig.Policy.RR, List.of(custom));

        assertSame(second, selector.select(List.of(first, second)).orElseThrow());
    }

    @Test
    void shouldRejectDuplicateStrategiesInsteadOfDependingOnDiscoveryOrder() {
        IllegalStateException error = assertThrows(IllegalStateException.class,
                () -> new UpstreamSelector(AgentConfig.Policy.RR,
                        List.of(new RoundRobinPolicy(), new RoundRobinPolicy())));

        assertEquals("Multiple selection strategies registered for RR", error.getMessage());
    }

    @Test
    void shouldExplainMissingConfiguredStrategyAtInitialization() {
        IllegalStateException error = assertThrows(IllegalStateException.class,
                () -> new UpstreamSelector(AgentConfig.Policy.LEAST_CONN, List.of(new RoundRobinPolicy())));

        assertEquals("No selection strategy registered for agent.selection.policy=LEAST_CONN", error.getMessage());
    }
}
