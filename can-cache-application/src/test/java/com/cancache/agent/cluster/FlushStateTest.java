package com.cancache.agent.cluster;

import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FlushStateTest {
    @Test
    void scheduledStateActivatesOnEveryPeerAndStaysActiveAfterClockRollback() {
        var clock = new AtomicLong(1_000);
        var source = new FlushState(clock::get);
        var peer = new FlushState(clock::get);
        var plan = source.schedule(500);
        peer.merge(FlushState.Snapshot.decode(plan.encode()));
        assertEquals(FlushState.Generation.INITIAL, peer.active());
        assertTrue(FlushState.allows("previous", peer.active()));

        clock.set(1_500);
        assertEquals(plan.latest(), source.active());
        assertEquals(plan.latest(), peer.active());
        assertFalse(FlushState.allows("previous", peer.active()));
        clock.set(1_200);
        peer.merge(plan);
        assertEquals(plan.latest(), peer.active());
    }

    @Test
    void staleScheduleCannotReplaceNewerPlanOrRollBackItsCutoff() {
        var clock = new AtomicLong(1_000);
        var state = new FlushState(clock::get);
        var old = state.schedule(100);
        var latest = state.schedule(300);
        clock.set(1_100);
        state.merge(old);
        assertEquals(latest.latest(), state.snapshot().latest());
        assertEquals(FlushState.Generation.INITIAL, state.active());
        clock.set(1_300);
        assertEquals(latest.latest(), state.active());
        clock.set(1_400);
        state.merge(old);
        assertEquals(latest.latest(), state.active());
    }
}
