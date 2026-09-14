import { test } from "node:test";
import assert from "node:assert/strict";
import { createPoller } from "../../main/resources/META-INF/resources/agent/modules/poller.js";
import { createAgentClient } from "../../main/resources/META-INF/resources/agent/modules/api.js";
import { createDashboardState, collectTraffic, agentEndpoints } from "../../main/resources/META-INF/resources/agent/modules/model.js";
import { endpoint } from "../../main/resources/META-INF/resources/agent/modules/format.js";

const snapshot = (seconds, incoming, outgoing, startedAt = "agent-1") => ({
    now: new Date(1_800_000_000_000 + seconds * 1000).toISOString(),
    startedAt, bytesIn: incoming, bytesOut: outgoing, activeConnections: 4, instances: []
});
const deferred = () => {
    let resolve, reject;
    const promise = new Promise((yes, no) => { resolve = yes; reject = no; });
    return { promise, resolve, reject };
};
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
