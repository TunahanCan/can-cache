package com.cancache.agent.service;

import com.cancache.agent.config.AgentConfig;
import com.cancache.agent.model.NodeStats;
import com.cancache.agent.selection.SelectionPolicy;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Any;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;

import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

@ApplicationScoped
public class UpstreamSelector {

    private final SelectionPolicy policy;

    @Inject
    public UpstreamSelector(AgentConfig config, @Any Instance<SelectionPolicy> policies) {
        this(config.selection().policy(), policies.stream().toList());
    }

    UpstreamSelector(AgentConfig.Policy configuredPolicy, List<SelectionPolicy> policies) {
        Objects.requireNonNull(configuredPolicy, "configuredPolicy");
        Map<AgentConfig.Policy, SelectionPolicy> registered = new EnumMap<>(AgentConfig.Policy.class);
        for (SelectionPolicy candidate : policies) {
            AgentConfig.Policy type = Objects.requireNonNull(candidate.type(), "selection policy type");
            if (registered.putIfAbsent(type, candidate) != null) {
                throw new IllegalStateException("Multiple selection strategies registered for " + type);
            }
        }
        policy = registered.get(configuredPolicy);
        if (policy == null) {
            throw new IllegalStateException("No selection strategy registered for agent.selection.policy="
                    + configuredPolicy);
        }
    }

    public Optional<NodeStats> select(List<NodeStats> readyNodes) {
        return policy.select(readyNodes);
    }
}
