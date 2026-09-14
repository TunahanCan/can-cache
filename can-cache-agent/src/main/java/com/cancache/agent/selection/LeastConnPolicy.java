package com.cancache.agent.selection;

import com.cancache.agent.config.AgentConfig;
import com.cancache.agent.model.NodeStats;
import jakarta.enterprise.context.ApplicationScoped;

import java.util.Comparator;
import java.util.List;
import java.util.Optional;

@ApplicationScoped
public class LeastConnPolicy implements SelectionPolicy {

    @Override
    public AgentConfig.Policy type() {
        return AgentConfig.Policy.LEAST_CONN;
    }

    @Override
    public Optional<NodeStats> select(List<NodeStats> available) {
        return available.stream()
                .min(Comparator.comparingInt(NodeStats::load)
                        .thenComparing(NodeStats::address));
    }
}
