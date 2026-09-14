package com.cancache.agent.selection;

import com.cancache.agent.config.AgentConfig;
import com.cancache.agent.model.NodeStats;
import jakarta.enterprise.context.ApplicationScoped;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

@ApplicationScoped
public class RoundRobinPolicy implements SelectionPolicy {

    private final AtomicInteger counter = new AtomicInteger();

    @Override
    public AgentConfig.Policy type() {
        return AgentConfig.Policy.RR;
    }

    @Override
    public Optional<NodeStats> select(List<NodeStats> available) {
        if (available.isEmpty()) {
            return Optional.empty();
        }
        int idx = Math.floorMod(counter.getAndIncrement(), available.size());
        return Optional.of(available.get(idx));
    }
}
