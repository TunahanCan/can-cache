import { test } from "node:test";
import assert from "node:assert/strict";
import { createPoller } from "../../main/resources/META-INF/resources/agent/modules/poller.js";
import { createAgentClient } from "../../main/resources/META-INF/resources/agent/modules/api.js";
import { createDashboardState, collectTraffic, interruptTraffic, trafficWindow, agentEndpoints, agentReady } from "../../main/resources/META-INF/resources/agent/modules/model.js";
import { renderChart } from "../../main/resources/META-INF/resources/agent/views/chart.js";
import { endpoint } from "../../main/resources/META-INF/resources/agent/modules/format.js";
import { createComparisonState, collectNodeTraffic, interruptComparison, toggleComparisonNode,
    comparisonWindow, comparisonSeries, comparisonCsv, sortNodes } from "../../main/resources/META-INF/resources/agent/modules/comparison.js";

const snapshot = (seconds, incoming, outgoing, startedAt = "agent-1") => ({
    now: new Date(1_800_000_000_000 + seconds * 1000).toISOString(),
    startedAt, bytesIn: incoming, bytesOut: outgoing, activeConnections: 4, instances: []
});
const deferred = () => {
    let resolve, reject;
    const promise = new Promise((yes, no) => { resolve = yes; reject = no; });
    return { promise, resolve, reject };
};

test("readiness requires routable upstreams and every enabled listener", () => {
    const healthy = { listening: true, accepting: true, healthyInstances: 1,
        agent: { registrationEnabled: true }, registrationListening: true };
    assert.equal(agentReady(healthy), true);
    assert.equal(agentReady(null), false);
    assert.equal(agentReady({ ...healthy, healthyInstances: 0 }), false);
    assert.equal(agentReady({ ...healthy, accepting: false }), false);
    assert.equal(agentReady({ ...healthy, listening: false }), false);
    assert.equal(agentReady({ ...healthy, registrationListening: false }), false);
    assert.equal(agentReady({ ...healthy, agent: { registrationEnabled: false }, registrationListening: false }), true);
});
function harness(request) {
    let id = 0;
    const timers = new Map(), data = [], errors = [], loading = [];
    const poller = createPoller({
        request, onData: value => data.push(value), onError: error => errors.push(error),
        onLoading: value => loading.push(value), intervalMs: 3000,
        timers: {
            setTimeout: (callback, delay) => { timers.set(++id, { callback, delay }); return id; },
            clearTimeout: key => timers.delete(key)
        }
    });
    return { poller, timers, data, errors, loading };
}

test("traffic uses counter deltas over elapsed time and ignores duplicate timestamps", () => {
    const state = createDashboardState();
    collectTraffic(state, snapshot(0, 100, 200));
    collectTraffic(state, snapshot(0, 100, 200));
    assert.equal(state.samples.length, 0);
    collectTraffic(state, snapshot(3, 400, 800));
    assert.equal(state.samples[0].incoming, 100);
    assert.equal(state.samples[0].outgoing, 200);
});

for (const [reason, reset] of [
    ["clock rollback", snapshot(-3, 500, 900)],
    ["counter reset", snapshot(6, 1, 2)],
    ["agent restart", snapshot(6, 500, 900, "agent-2")]
]) {
    test(`traffic starts a fresh baseline after ${reason}`, () => {
        const state = createDashboardState();
        collectTraffic(state, snapshot(0, 100, 200));
        collectTraffic(state, snapshot(3, 400, 800));
        collectTraffic(state, reset);
        assert.equal(state.samples.length, 0);
        const next = { ...reset, now: new Date(Date.parse(reset.now) + 3000).toISOString(), bytesIn: reset.bytesIn + 300, bytesOut: reset.bytesOut + 600 };
        collectTraffic(state, next);
        assert.equal(state.samples[0].incoming, 100);
        assert.equal(state.samples[0].outgoing, 200);
    });
}

test("traffic retains only its bounded five-minute window", () => {
    const state = createDashboardState();
    for (let second = 0; second <= 600; second += 3) collectTraffic(state, snapshot(second, second * 100, second * 200));
    assert.ok(state.samples.length <= 120);
    assert.ok(state.samples.every(item => item.time >= Date.parse(snapshot(300).now)));
});

test("overview requires a new baseline after pause, failure and long observation gaps", () => {
    const state = createDashboardState();
    const data = second => snapshot(second, second * 100, second * 200);
    collectTraffic(state, data(0)); collectTraffic(state, data(3));
    assert.equal(state.latestTraffic.incoming, 100);
    interruptTraffic(state);
    collectTraffic(state, data(6), false);
    assert.equal(state.latestTraffic, null, "manual refresh during pause is not a traffic observation");
    collectTraffic(state, data(9));
    assert.equal(state.latestTraffic, null);
    collectTraffic(state, data(12));
    interruptTraffic(state);
    collectTraffic(state, data(15)); collectTraffic(state, data(18));
    collectTraffic(state, data(60));
    assert.equal(state.latestTraffic, null);
    collectTraffic(state, data(63));
    assert.deepEqual(trafficWindow(state).segments.map(segment => segment.map(sample => [sample.from, sample.time])),
        [[0, 3], [9, 12], [15, 18], [60, 63]].map(([from, time]) => [[Date.parse(data(from).now), Date.parse(data(time).now)]]));
    collectTraffic(state, data(663));
    assert.equal(state.latestTraffic, null);
    assert.equal(trafficWindow(state).samples.length, 0, "a 600-second average must not enter the 90-second window");
});

test("overview remembers agent identity across interruptions and filters whole intervals by window", () => {
    const state = createDashboardState();
    collectTraffic(state, snapshot(0, 0, 0)); collectTraffic(state, snapshot(3, 300, 600));
    interruptTraffic(state);
    collectTraffic(state, snapshot(6, 0, 0, "agent-2"));
    assert.equal(state.samples.length, 0);
    collectTraffic(state, snapshot(9, 300, 600, "agent-2"));
    state.range = 2;
    assert.equal(trafficWindow(state).samples.length, 0, "do not attribute bytes outside the window to its final timestamp");
});

test("overview chart draws separate lines and fill areas across gaps and hides stale rates", () => {
    const elements = new Map();
    const element = () => ({ attributes: {}, textContent: "", children: [],
        setAttribute(key, value) { this.attributes[key] = value; },
        replaceChildren(...children) { this.children = children; },
        querySelector() { return this.path ??= element(); } });
    const previousDocument = globalThis.document;
    globalThis.document = {
        getElementById(id) { if (!elements.has(id)) elements.set(id, element()); return elements.get(id); },
        createElement: element
    };
    try {
        const state = createDashboardState();
        for (const second of [0, 3, 6, 30, 33]) collectTraffic(state, snapshot(second, second * 100, second * 200));
        renderChart(state);
        assert.equal(elements.get("traffic-line-in").attributes.d.match(/M/g).length, 2);
        assert.equal(elements.get("traffic-area").attributes.d.match(/Z/g).length, 2);
        assert.equal(elements.get("rate-in").textContent, "100 B/sn");
        state.stale = true; interruptTraffic(state); renderChart(state);
        assert.equal(elements.get("rate-in").textContent, "—");
        assert.equal(elements.get("chart-empty").hidden, true, "historical samples remain visible");
        state.stale = false; state.autoRefresh = false; renderChart(state);
        assert.equal(elements.get("rate-out").textContent, "—");
    } finally {
        if (previousDocument === undefined) delete globalThis.document;
        else globalThis.document = previousDocument;
    }
});

test("poller prevents overlapping requests and schedules after completion", async () => {
    const pending = deferred();
    let requests = 0;
    const { poller, timers, data, loading } = harness(() => { requests++; return pending.promise; });
    const first = poller.refresh();
    await poller.refresh();
    assert.equal(requests, 1);
    assert.equal(timers.size, 0);
    pending.resolve("snapshot");
    await first;
    assert.deepEqual(data, ["snapshot"]);
    assert.deepEqual(loading, [true, false]);
    assert.equal(timers.size, 1);
    assert.equal([...timers.values()][0].delay, 3000);
    poller.dispose();
});

test("pausing during an in-flight refresh prevents automatic rescheduling", async () => {
    const pending = deferred();
    const { poller, timers, data } = harness(() => pending.promise);
    const first = poller.refresh();
    poller.setEnabled(false);
    pending.resolve("last snapshot");
    await first;
    assert.deepEqual(data, ["last snapshot"]);
    assert.equal(timers.size, 0);
    await poller.refresh();
    assert.equal(data.length, 2, "manual refresh still works while paused");
    assert.equal(timers.size, 0);
});

test("poller reports a failed request then schedules recovery", async () => {
    let fails = true;
    const { poller, timers, errors, data } = harness(async () => {
        if (fails) throw new Error("offline");
        return "recovered";
    });
    await poller.refresh();
    assert.equal(errors[0].message, "offline");
    assert.equal(timers.size, 1);
    fails = false;
    await [...timers.values()][0].callback();
    assert.deepEqual(data, ["recovered"]);
    assert.equal(timers.size, 1);
    poller.dispose();
});

test("disposed poller ignores late responses and creates no new timers", async () => {
    const pending = deferred();
    const { poller, timers, data } = harness(() => pending.promise);
    const first = poller.refresh();
    poller.dispose();
    pending.resolve("late response");
    await first;
    await poller.refresh();
    assert.deepEqual(data, []);
    assert.equal(timers.size, 0);
});

test("endpoint formatting preserves IPv6 and unknown metadata", () => {
    assert.equal(endpoint("::1", 11211), "[::1]:11211");
    assert.equal(endpoint("[::1]", 11211), "[::1]:11211");
    for (const [host, port] of [[null, 11211], ["", 11211], ["cache", null], ["cache", 0], ["cache", 65536]]) {
        assert.equal(endpoint(host, port), "—");
    }
    const rows = agentEndpoints({ agent: { registrationEnabled: false, registrationHost: "127.0.0.1", registrationPort: 11311 } }, "localhost");
    assert.equal(rows[2][2], null, "disabled listener is not offered as a live endpoint");
});

test("HTTP adapter rejects failed HTTP and malformed snapshots", async () => {
    const badHttp = createAgentClient({ fetcher: async () => ({ ok: false, status: 503 }) });
    await assert.rejects(badHttp.getSnapshot(), /HTTP 503/);
    for (const data of [{}, { now: "invalid", instances: [] }, { now: new Date().toISOString(), instances: {} }]) {
        const client = createAgentClient({ fetcher: async () => ({ ok: true, json: async () => data }) });
        await assert.rejects(client.getSnapshot(), /Geçersiz durum yanıtı/);
    }
});

test("HTTP adapter aborts hung requests and disables HTTP cache", async () => {
    const client = createAgentClient({ timeoutMs: 10, fetcher: (url, options) => {
        assert.equal(url, "/agent/instances");
        assert.equal(options.cache, "no-store");
        return new Promise((resolve, reject) => options.signal.addEventListener("abort", () => reject(options.signal.reason), { once: true }));
    } });
    await assert.rejects(client.getSnapshot(), error => error.name === "AbortError");
});

const node = (address, incoming, outgoing = 0, errors = 0) => ({ address, nodeId: address,
    bytesIn: incoming, bytesOut: outgoing, errorCount: errors, totalConnections: 1,
    activeConnections: 2, pendingConnections: 1 });
const nodeSnapshot = (seconds, nodes, startedAt = "agent-1") => ({ ...snapshot(seconds, 0, 0, startedAt), instances: nodes });

test("comparison aligns per-node rates and reports traffic shares over the same intervals", () => {
    const state = createComparisonState();
    collectNodeTraffic(state, nodeSnapshot(0, [node("a", 100, 200), node("b", 200, 300)]));
    collectNodeTraffic(state, nodeSnapshot(3, [node("a", 400, 500, 2), node("b", 800, 900, 1)]));
    assert.equal(state.latest.nodes.get("a").incomingRate, 100);
    assert.equal(state.latest.nodes.get("b").outgoingRate, 200);
    const window = comparisonWindow(state);
    assert.equal(window.seconds, 3);
    assert.equal(window.bytes, 1800);
    assert.deepEqual(window.totals.get("a"), { incoming: 300, outgoing: 300, errors: 2 });
    assert.deepEqual(state.selected, ["a", "b"]);
});

test("comparison enforces four selections and preserves an intentional empty selection", () => {
    const state = createComparisonState();
    for (const address of ["a", "b", "c", "d"]) assert.equal(toggleComparisonNode(state, address), true);
    assert.equal(toggleComparisonNode(state, "e"), false);
    assert.deepEqual(state.selected, ["a", "b", "c", "d"]);
    for (const address of [...state.selected]) toggleComparisonNode(state, address);
    collectNodeTraffic(state, nodeSnapshot(0, [node("a", 1), node("b", 2)]));
    assert.deepEqual(state.selected, []);
});

test("comparison distinguishes a measured zero from a missing counter or initial baseline", () => {
    const state = createComparisonState();
    collectNodeTraffic(state, nodeSnapshot(0, [node("a", 10), node("b", 20)]));
    assert.equal(state.latest, null);
    assert.equal(comparisonCsv(state), null);
    collectNodeTraffic(state, nodeSnapshot(3, [node("a", 10), node("b", 20)]));
    assert.equal(state.latest.nodes.get("a").incomingRate, 0);
    collectNodeTraffic(state, nodeSnapshot(6, [node("a", 10), { ...node("b", 20), bytesIn: undefined }]));
    assert.equal(state.latest.nodes.has("b"), false);
    assert.equal(comparisonWindow(state).aligned.length, 1);
});

for (const [reason, replacement] of [
    ["agent restart", nodeSnapshot(6, [node("a", 40), node("b", 60)], "agent-2")],
    ["clock rollback", nodeSnapshot(-1, [node("a", 40), node("b", 60)])]
]) {
    test(`comparison resets all history after ${reason}`, () => {
        const state = createComparisonState();
        collectNodeTraffic(state, nodeSnapshot(0, [node("a", 10), node("b", 20)]));
        collectNodeTraffic(state, nodeSnapshot(3, [node("a", 20), node("b", 40)]));
        collectNodeTraffic(state, replacement);
        assert.equal(state.samples.length, 0);
        assert.equal(state.latest, null);
        assert.deepEqual(state.selected, ["a", "b"]);
    });
}

test("counter reset creates a gap for that node without erasing other nodes' observations", () => {
    const state = createComparisonState();
    for (const [second, a, b] of [[0, 10, 20], [3, 20, 40], [6, 1, 60], [9, 11, 80]]) {
        collectNodeTraffic(state, nodeSnapshot(second, [node("a", a), node("b", b)]));
    }
    assert.equal(state.samples[1].nodes.has("a"), false);
    const series = comparisonSeries(state);
    assert.equal(series[0].segments.length, 2);
    assert.equal(series[1].segments.length, 1);
    assert.equal(comparisonWindow(state).seconds, 6);
});

test("disappearing nodes require a fresh baseline and are excluded from common-period totals", () => {
    const state = createComparisonState();
    collectNodeTraffic(state, nodeSnapshot(0, [node("a", 0), node("b", 0)]));
    collectNodeTraffic(state, nodeSnapshot(3, [node("a", 30), node("b", 30)]));
    collectNodeTraffic(state, nodeSnapshot(6, [node("a", 60)]));
    collectNodeTraffic(state, nodeSnapshot(9, [node("a", 90), node("b", 90)]));
    assert.equal(state.latest.nodes.has("b"), false);
    collectNodeTraffic(state, nodeSnapshot(12, [node("a", 120), node("b", 120)]));
    const window = comparisonWindow(state);
    assert.equal(window.seconds, 6);
    assert.equal(window.totals.get("a").incoming, 60);
    assert.equal(window.totals.get("b").incoming, 60);
    assert.equal(comparisonSeries(state)[1].segments.length, 2);
});

test("a changed node identity establishes a new baseline even if its counters increased", () => {
    const state = createComparisonState();
    collectNodeTraffic(state, nodeSnapshot(0, [node("a", 0), node("b", 0)]));
    collectNodeTraffic(state, nodeSnapshot(3, [node("a", 30), { ...node("b", 30), nodeId: "replacement" }]));
    assert.equal(state.latest.nodes.has("b"), false);
});

test("paused, failed and long-gap observations never bridge missing measurement intervals", () => {
    const state = createComparisonState();
    const data = second => nodeSnapshot(second, [node("a", second * 10), node("b", second * 20)]);
    collectNodeTraffic(state, data(0)); collectNodeTraffic(state, data(3));
    collectNodeTraffic(state, data(6), false);
    assert.equal(state.latest, null);
    collectNodeTraffic(state, data(9));
    assert.equal(state.latest, null);
    collectNodeTraffic(state, data(12));
    interruptComparison(state);
    collectNodeTraffic(state, data(15)); collectNodeTraffic(state, data(18));
    collectNodeTraffic(state, data(40));
    assert.equal(state.latest, null);
    collectNodeTraffic(state, data(43));
    assert.equal(comparisonSeries(state)[0].segments.length, 4);
    assert.equal(comparisonWindow(state).seconds, 12);
});

test("duplicate timestamps do not create samples or corrupt the preceding counter baseline", () => {
    const state = createComparisonState();
    collectNodeTraffic(state, nodeSnapshot(0, [node("a", 0), node("b", 0)]));
    collectNodeTraffic(state, nodeSnapshot(0, [node("a", 50), node("b", 50)]));
    assert.equal(state.samples.length, 0);
    collectNodeTraffic(state, nodeSnapshot(3, [node("a", 60), node("b", 60)]));
    assert.equal(state.latest.nodes.get("a").incoming, 60);
});

test("comparison keeps bounded history and prioritizes selected nodes above its tracking limit", () => {
    const state = createComparisonState();
    toggleComparisonNode(state, "599"); toggleComparisonNode(state, "598");
    for (let second = 0; second <= 600; second += 3) {
        collectNodeTraffic(state, nodeSnapshot(second, Array.from({ length: 600 }, (_, i) => node(String(i), second))));
    }
    assert.ok(state.samples.length <= 120);
    assert.ok(state.samples.every(sample => sample.time >= state.time - 300000 && sample.nodes.size <= 512));
    assert.ok(state.latest.nodes.has("599"));
    assert.ok(state.latest.nodes.has("598"));
});

test("comparison CSV exports only shared intervals and escapes spreadsheet formulas and quotes", () => {
    const state = createComparisonState(), unsafe = '=HYPERLINK("bad", "name")';
    collectNodeTraffic(state, nodeSnapshot(0, [node(unsafe, 0), node("b", 0)]));
    collectNodeTraffic(state, nodeSnapshot(3, [node(unsafe, 30), node("b", 60)]));
    collectNodeTraffic(state, nodeSnapshot(6, [node(unsafe, 60)]));
    const csv = comparisonCsv(state);
    assert.equal(csv.trim().split("\r\n").length, 3);
    assert.ok(csv.includes('"\'=HYPERLINK(""bad"", ""name"")"'));
    assert.ok(csv.includes('"30","0","10","0"'));
});

test("node sorting includes pending load, is deterministic and never mutates API data", () => {
    const nodes = [node("a", 300), { ...node("b", 200), pendingConnections: 20 }];
    assert.deepEqual(sortNodes(nodes, "load").map(item => item.address), ["b", "a"]);
    assert.deepEqual(sortNodes(nodes, "traffic").map(item => item.address), ["a", "b"]);
    assert.deepEqual(nodes.map(item => item.address), ["a", "b"]);
});
