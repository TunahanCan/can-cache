import { number } from "./format.js";
import { createComparisonState } from "./comparison.js";

export function createDashboardState() {
    return { autoRefresh: true, payload: null, stale: false, view: "overview",
        nodeFilter: "ALL", search: "", eventFilter: "ALL", range: 90, samples: [], previous: null,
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
export function collectTraffic(state, data) {
    const current = { time: new Date(data.now).getTime(), incoming: number(data.bytesIn), outgoing: number(data.bytesOut), startedAt: data.startedAt };
    if (!Number.isFinite(current.time)) return;
    const previous = state.previous;
    if (previous && (current.time < previous.time || previous.startedAt !== current.startedAt || current.incoming < previous.incoming || current.outgoing < previous.outgoing)) {
        state.samples = []; state.previous = null;
    }
    if (state.previous && current.time > state.previous.time) {
        const seconds = (current.time - state.previous.time) / 1000;
        state.samples.push({ time: current.time, incoming: (current.incoming - state.previous.incoming) / seconds,
            outgoing: (current.outgoing - state.previous.outgoing) / seconds, connections: number(data.activeConnections) });
        state.samples = state.samples.filter(sample => sample.time >= current.time - 300000).slice(-120);
    }
    if (!state.previous || current.time > state.previous.time) state.previous = current;
}
