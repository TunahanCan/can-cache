import { list, number, nodeName } from "./format.js";

const WINDOW_MS = 300000;
const MAX_SAMPLES = 120;
const MAX_NODES = 512;
const MAX_INTERVAL_MS = 15000;
export const COMPARISON_COLORS = ["#1689a5", "#3b9563", "#bc8336", "#9471c4"];

export function createComparisonState() {
    return { selected: [], initialized: false, range: 90, direction: "total", search: "",
        samples: [], previous: null, latest: null, time: null, startedAt: null };
}

export function toggleComparisonNode(state, address) {
    state.initialized = true;
    if (state.selected.includes(address)) {
        state.selected = state.selected.filter(item => item !== address);
        return true;
    }
    if (state.selected.length >= 4) return false;
    state.selected = [...state.selected, address];
    return true;
}

export function interruptComparison(state) {
    state.previous = null;
    state.latest = null;
}

function counters(node) {
    const values = [node.bytesIn, node.bytesOut, node.errorCount, node.totalConnections];
    if (!values.every(value => typeof value === "number" && Number.isFinite(value) && value >= 0)) return null;
    return { incoming: node.bytesIn, outgoing: node.bytesOut, errors: node.errorCount,
        totalConnections: node.totalConnections, active: number(node.activeConnections),
        pending: number(node.pendingConnections), identity: `${node.nodeId || ""}\n${node.registeredAt || ""}` };
}

/** All nodes in an interval share the same server timestamps. Missing data never becomes zero. */
export function collectNodeTraffic(state, data, observe = true) {
    const time = new Date(data.now).getTime();
    if (!Number.isFinite(time)) return;
    if ((state.startedAt !== null && state.startedAt !== data.startedAt)
            || (state.time !== null && time < state.time)) {
        state.samples = [];
        interruptComparison(state);
    }
    state.startedAt = data.startedAt;
    state.time = time;
    state.samples = state.samples.filter(sample => sample.time >= time - WINDOW_MS).slice(-MAX_SAMPLES);
    const nodes = list(data.instances).filter(node => typeof node.address === "string");
    if (!state.initialized && nodes.length) {
        state.selected = nodes.slice(0, 2).map(node => node.address);
        state.initialized = true;
    }
    if (!observe) { interruptComparison(state); return; }
    if (state.previous?.time === time) return;
    // Bound memory even when discovery supplies more nodes than the registration limit.
    const tracked = [...nodes.filter(node => state.selected.includes(node.address)),
        ...nodes.filter(node => !state.selected.includes(node.address))].slice(0, MAX_NODES);
    const current = new Map(tracked.map(node => [node.address, counters(node)]).filter(([, value]) => value));
    state.latest = null;
    if (state.previous && time - state.previous.time <= MAX_INTERVAL_MS) {
        const seconds = (time - state.previous.time) / 1000;
        const observed = new Map();
        for (const [address, value] of current) {
            const before = state.previous.nodes.get(address);
            if (!before || value.identity !== before.identity
                    || ["incoming", "outgoing", "errors", "totalConnections"].some(key => value[key] < before[key])) continue;
            const incoming = value.incoming - before.incoming, outgoing = value.outgoing - before.outgoing;
            observed.set(address, { incoming, outgoing, incomingRate: incoming / seconds,
                outgoingRate: outgoing / seconds, errors: value.errors - before.errors,
                active: value.active, pending: value.pending });
        }
        state.latest = { from: state.previous.time, time, seconds, nodes: observed };
        state.samples.push(state.latest);
        state.samples = state.samples.slice(-MAX_SAMPLES);
    }
    state.previous = { time, nodes: current };
}

export function comparisonWindow(state) {
    const end = state.time ?? 0, start = end - state.range * 1000;
    const intervals = state.samples.filter(sample => sample.from >= start && sample.time <= end);
    const aligned = state.selected.length >= 2
        ? intervals.filter(sample => state.selected.every(address => sample.nodes.has(address))) : [];
    const totals = new Map(state.selected.map(address => [address, { incoming: 0, outgoing: 0, errors: 0 }]));
    for (const sample of aligned) {
        for (const address of state.selected) {
            const value = sample.nodes.get(address), total = totals.get(address);
            total.incoming += value.incoming; total.outgoing += value.outgoing; total.errors += value.errors;
        }
    }
    return { start, end, intervals, aligned, totals,
        seconds: aligned.reduce((sum, sample) => sum + sample.seconds, 0),
        bytes: [...totals.values()].reduce((sum, value) => sum + value.incoming + value.outgoing, 0) };
}

export function trafficRate(value, direction) {
    return direction === "in" ? value.incomingRate : direction === "out" ? value.outgoingRate
        : value.incomingRate + value.outgoingRate;
}

/** Separate paths expose interruptions instead of interpolating through missing observations. */
export function comparisonSeries(state, window = comparisonWindow(state)) {
    return state.selected.map(address => {
        const segments = [];
        let segment = null, previousTime = null;
        for (const sample of window.intervals) {
            const value = sample.nodes.get(address);
            if (!value) { segment = null; previousTime = null; continue; }
            if (!segment || sample.from !== previousTime) { segment = []; segments.push(segment); }
            segment.push({ time: sample.time, value: trafficRate(value, state.direction) });
            previousTime = sample.time;
        }
        return { address, segments };
    });
}

export function sortNodes(nodes, sort = "name") {
    const compareName = (a, b) => nodeName(a).localeCompare(nodeName(b), "tr") || a.address.localeCompare(b.address);
    const value = { load: node => number(node.activeConnections) + number(node.pendingConnections),
        traffic: node => number(node.bytesIn) + number(node.bytesOut), errors: node => number(node.errorCount) }[sort];
    return [...nodes].sort(value ? (a, b) => value(b) - value(a) || compareName(a, b) : compareName);
}

function csvCell(value) {
    let text = String(value);
    if (/^[=+\-@\t\r]/.test(text)) text = `'${text}`;
    return `"${text.replaceAll('"', '""')}"`;
}

export function comparisonCsv(state) {
    const { aligned } = comparisonWindow(state);
    if (!aligned.length) return null;
    const rows = [["interval_start", "interval_end", "agent_started_at", "node", "bytes_in", "bytes_out",
        "bytes_in_per_second", "bytes_out_per_second", "errors_in_interval", "active_connections", "pending_connections"]];
    for (const sample of aligned) {
        for (const address of state.selected) {
            const value = sample.nodes.get(address);
            rows.push([new Date(sample.from).toISOString(), new Date(sample.time).toISOString(), state.startedAt,
                address, value.incoming, value.outgoing, value.incomingRate, value.outgoingRate,
                value.errors, value.active, value.pending]);
        }
    }
    return rows.map(row => row.map(csvCell).join(",")).join("\r\n") + "\r\n";
}
