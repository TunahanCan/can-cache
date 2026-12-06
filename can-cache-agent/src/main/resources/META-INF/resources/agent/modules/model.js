import { number } from "./format.js";
import { createComparisonState } from "./comparison.js";

export function createDashboardState() {
    return { autoRefresh: true, payload: null, stale: false, view: "overview",
        nodeFilter: "ALL", search: "", eventFilter: "ALL", range: 90, samples: [], previous: null,
        trafficTime: null, trafficStartedAt: null, latestTraffic: null,
        dialogAddress: null, dialogOpenerKey: null, nodeSort: "name", comparison: createComparisonState() };
}

export function agentReady(data) {
    return Boolean(data?.listening && data?.accepting && number(data.healthyInstances) > 0
        && (!data.agent?.registrationEnabled || data.registrationListening));
}

export function agentEndpoints(data, hostname = location.hostname) {
    const agent = data.agent || {};
    return [
        ["Cache proxy", agent.host, agent.proxyPort, "TCP", "terminal"],
        ["Yönetim HTTP", hostname, agent.httpPort, "HTTP", "grid"],
        [agent.registrationEnabled === false ? "Kayıt servisi · kapalı" : "Instance kaydı", agent.registrationHost, agent.registrationEnabled === false ? null : agent.registrationPort, "TCP", "network"]
    ];
}
export function eventKind(event) {
    if (/\[(ERR(?:OR)?|WARN)\s*\]|\[HEALTH\].*\bDOWN\b|failed|failure|rejected|unhealthy/i.test(event)) return "ERROR";
    if (/\[REG\]|register|registration/i.test(event)) return "REG";
    return "INFO";
}
export function interruptTraffic(state) {
    state.previous = null;
    state.latestTraffic = null;
}

export function collectTraffic(state, data, observe = true) {
    const current = { time: new Date(data.now).getTime(), incoming: number(data.bytesIn), outgoing: number(data.bytesOut), startedAt: data.startedAt };
    if (!Number.isFinite(current.time)) return;
    const previous = state.previous;
    if ((state.trafficTime !== null && current.time < state.trafficTime)
            || (state.trafficStartedAt !== null && state.trafficStartedAt !== current.startedAt)
            || (previous && (current.incoming < previous.incoming || current.outgoing < previous.outgoing))) {
        state.samples = []; interruptTraffic(state);
    }
    state.trafficTime = current.time;
    state.trafficStartedAt = current.startedAt;
    state.samples = state.samples.filter(sample => sample.time >= current.time - 300000).slice(-120);
    if (!observe) { interruptTraffic(state); return; }
    if (state.previous?.time === current.time) return;
    state.latestTraffic = null;
    if (state.previous && current.time - state.previous.time <= 15000) {
        const seconds = (current.time - state.previous.time) / 1000;
        state.latestTraffic = { from: state.previous.time, time: current.time,
            incoming: (current.incoming - state.previous.incoming) / seconds,
            outgoing: (current.outgoing - state.previous.outgoing) / seconds, connections: number(data.activeConnections) };
        state.samples.push(state.latestTraffic);
        state.samples = state.samples.slice(-120);
    }
    state.previous = current;
}

export function trafficWindow(state) {
    const end = state.trafficTime ?? 0, start = end - state.range * 1000;
    const samples = state.samples.filter(sample => sample.from >= start && sample.time <= end);
    const segments = [];
    for (const sample of samples) {
        if (segments.at(-1)?.at(-1).time !== sample.from) segments.push([]);
        segments.at(-1).push(sample);
    }
    return { start, end, samples, segments };
}
