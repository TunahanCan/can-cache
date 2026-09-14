package com.cancache.agent.selection;

import com.cancache.agent.config.AgentConfig;
import com.cancache.agent.model.NodeStats;

import java.util.List;
import java.util.Optional;

/**
 * A thread-safe upstream selection strategy. Add a policy identifier to
 * {@link AgentConfig.Policy} and a CDI bean implementing this interface to
 * support a new strategy; the selector discovers implementations automatically.
 */
public interface SelectionPolicy {

    AgentConfig.Policy type();

    Optional<NodeStats> select(List<NodeStats> available);
}
