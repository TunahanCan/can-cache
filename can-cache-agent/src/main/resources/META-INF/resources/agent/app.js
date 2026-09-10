(() => {
    "use strict";

    const $ = id => document.getElementById(id);
    const REFRESH_MS = 3000;
    const state = {
        autoRefresh: true, loading: false, timer: null, payload: null, stale: false,
        view: "overview", nodeFilter: "ALL", search: "", eventFilter: "ALL", range: 90,
        samples: [], previous: null, toastTimer: null, dialogAddress: null, dialogOpenerKey: null
    };
    const paths = {
        layers: '<path d="m3 7 9-4 9 4-9 4Zm0 5 9 4 9-4M3 17l9 4 9-4"/>',
        grid: '<rect x="3" y="3" width="7" height="7" rx="1.5"/><rect x="14" y="3" width="7" height="7" rx="1.5"/><rect x="3" y="14" width="7" height="7" rx="1.5"/><rect x="14" y="14" width="7" height="7" rx="1.5"/>',
        server: '<rect x="3" y="3" width="18" height="7" rx="2"/><rect x="3" y="14" width="18" height="7" rx="2"/><path d="M7 6.5h.01M7 17.5h.01M15 6.5h3M15 17.5h3"/>',
        network: '<rect x="8" y="3" width="8" height="6" rx="1"/><rect x="2" y="16" width="7" height="5" rx="1"/><rect x="15" y="16" width="7" height="5" rx="1"/><path d="M12 9v4H5.5v3M12 13h6.5v3"/>',
        activity: '<path d="M2 12h5l3-8 4 16 3-8h5"/>',
        list: '<path d="M8 5h13M8 12h13M8 19h13M3 5h.01M3 12h.01M3 19h.01"/>',
        external: '<path d="M14 3h7v7M21 3l-11 11M10 3H5a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h14a2 2 0 0 0 2-2v-5"/>',
        pulse: '<path d="M2 12h5l3-7 4 14 3-7h5"/>',
        chart: '<path d="M3 3v18h18M7 15l4-5 4 3 6-8"/>',
        terminal: '<rect x="3" y="4" width="18" height="16" rx="2"/><path d="m7 9 3 3-3 3M13 15h4"/>',
        menu: '<path d="M4 6h16M4 12h16M4 18h16"/>',
        moon: '<path d="M21 13A9 9 0 0 1 11 3a9 9 0 1 0 10 10Z"/>',
        sun: '<circle cx="12" cy="12" r="4"/><path d="M12 2v2M12 20v2M2 12h2M20 12h2M5 5l1.5 1.5M17.5 17.5 19 19M5 19l1.5-1.5M17.5 6.5 19 5"/>',
        shield: '<path d="m12 3 8 3v6c0 5-8 9-8 9s-8-4-8-9V6Zm-4 9 3 3 5-6"/>',
        download: '<path d="M12 3v12m-5-5 5 5 5-5M4 15v5h16v-5"/>',
        refresh: '<path d="M20 7a9 9 0 0 0-15-2L2 8m0-5v5h5M4 17a9 9 0 0 0 15 2l3-3m0 5v-5h-5"/>',
        pause: '<path d="M9 5v14M15 5v14"/>',
        play: '<path d="m8 4 12 8-12 8Z"/>',
        connections: '<path d="m9 15 6-6m-4-3 2-2a5 5 0 0 1 7 7l-2 2M6 11l-2 2a5 5 0 0 0 7 7l2-2"/>',
        arrows: '<path d="M7 3v18m-4-4 4 4 4-4M17 21V3m-4 4 4-4 4 4"/>',
        clock: '<circle cx="12" cy="12" r="9"/><path d="M12 7v5l3 2"/>',
        "arrow-down": '<path d="M12 4v16m-6-6 6 6 6-6"/>',
        "arrow-up": '<path d="M12 20V4m-6 6 6-6 6 6"/>',
        "arrow-right": '<path d="M4 12h16m-6-6 6 6-6 6"/>',
        "chevron-right": '<path d="m9 5 7 7-7 7"/>',
        search: '<circle cx="10.5" cy="10.5" r="6.5"/><path d="m16 16 5 5"/>',
        info: '<circle cx="12" cy="12" r="9"/><path d="M12 11v6M12 7h.01"/>',
        warning: '<path d="m12 3 10 18H2Zm0 6v5M12 17h.01"/>',
        close: '<path d="m6 6 12 12M6 18 18 6"/>',
        check: '<path d="m5 12 4 4L19 6"/>',
        copy: '<rect x="8" y="8" width="13" height="13" rx="2"/><path d="M16 8V5a2 2 0 0 0-2-2H5a2 2 0 0 0-2 2v9a2 2 0 0 0 2 2h3"/>'
    };
    function el(tag, className = "", text) {
        const item = document.createElement(tag);
        item.className = className;
        if (text !== undefined) item.textContent = String(text);
        return item;
    }
    function icon(name, className = "") {
        const item = el("span", className);
        item.dataset.icon = name;
        // Only the constant icon dictionary is interpreted as markup. API values use textContent.
        item.innerHTML = `<svg viewBox="0 0 24 24" aria-hidden="true">${paths[name] || paths.info}</svg>`;
        return item;
    }
    document.querySelectorAll("[data-icon]").forEach(item => item.replaceChildren(...icon(item.dataset.icon).childNodes));
    const text = (id, value) => { $(id).textContent = value; };
    const number = value => Number.isFinite(Number(value)) ? Number(value) : 0;
    const fmt = value => number(value).toLocaleString("tr-TR", { maximumFractionDigits: 1 });
    const list = value => Array.isArray(value) ? value : [];
    function bytes(value) {
        let amount = Math.max(0, number(value));
        const units = ["B", "KB", "MB", "GB", "TB", "PB"];
        let index = 0;
        while (amount >= 1024 && index < units.length - 1) { amount /= 1024; index++; }
        return `${amount.toLocaleString("tr-TR", { maximumFractionDigits: index ? 1 : 0 })} ${units[index]}`;
    }
    function duration(seconds) {
        const value = Math.max(0, Math.floor(number(seconds)));
        if (value >= 86400) return `${Math.floor(value / 86400)}g ${Math.floor(value % 86400 / 3600)}sa`;
        if (value >= 3600) return `${Math.floor(value / 3600)}sa ${Math.floor(value % 3600 / 60)}dk`;
        if (value >= 60) return `${Math.floor(value / 60)}dk ${value % 60}sn`;
        return `${value}sn`;
    }
    function date(value, timeOnly = false) {
        if (value === null || value === undefined || value === "") return "—";
        const parsed = new Date(value);
        return Number.isNaN(parsed.getTime()) ? "—" : parsed.toLocaleString("tr-TR", timeOnly
            ? { hour: "2-digit", minute: "2-digit", second: "2-digit" }
            : { day: "2-digit", month: "short", hour: "2-digit", minute: "2-digit", second: "2-digit" });
    }
    const validPort = value => Number.isInteger(value) && value > 0 && value <= 65535;
    const endpoint = (host, port) => validPort(port) && host
        ? `${host.includes(":") && !host.startsWith("[") ? `[${host}]` : host}:${port}` : "—";
    const nodeName = node => node.nodeId || node.address || "Bilinmeyen instance";
    const nodeTone = node => node.state === "UP" ? "" : node.state === "DOWN" ? "down" : "neutral";
    const nodeLabel = node => node.state === "UP" ? "Sağlıklı" : node.state === "DOWN" ? "Sorunlu" : "Bekleniyor";
    function statusTag(node) {
        const tag = el("span", `tag ${nodeTone(node)}`);
        tag.append(el("i", `dot ${node.state === "UP" ? "" : node.state === "DOWN" ? "down" : "unknown"}`), document.createTextNode(nodeLabel(node)));
        return tag;
    }
    function copyButton(value, label, className = "icon-button") {
        const button = el("button", className, label);
        button.type = "button";
        button.dataset.copy = value;
        button.title = `${value} adresini kopyala`;
        button.setAttribute("aria-label", button.title);
        button.append(icon("copy"));
        return button;
    }
    function portBadge(host, port) {
        return validPort(port) ? copyButton(endpoint(host, port), port, "port-badge") : el("span", "unknown-value", "—");
    }
    function endpointRow(label, host, port, protocol, symbol) {
        const row = el("div", "endpoint-row");
        const content = el("div", "endpoint-text");
        const address = endpoint(host, port);
        content.append(el("small", "", label), el("code", "", address));
        content.title = address;
        row.append(icon(symbol, "endpoint-symbol"), content, el("span", "protocol-tag", protocol));
        if (address !== "—") row.append(copyButton(address));
        return row;
    }
    function preserveFocus(container, children) {
        const active = document.activeElement;
        const key = container.contains(active) ? active.dataset.focusKey : null;
        container.replaceChildren(...children);
        if (key) Array.from(container.querySelectorAll("[data-focus-key]")).find(item => item.dataset.focusKey === key)?.focus({ preventScroll: true });
    }
    function keyedButtons(container, prefix) {
        container.querySelectorAll("button").forEach((button, i) => { button.dataset.focusKey = `${prefix}:${i}`; });
    }
    function agentEndpoints(data) {
        const agent = data.agent || {};
        return [
            ["Cache proxy", agent.host, agent.proxyPort, "TCP", "terminal"],
            ["Yönetim HTTP", location.hostname, agent.httpPort, "HTTP", "grid"],
            [agent.registrationEnabled === false ? "Kayıt servisi · kapalı" : "Instance kaydı", agent.registrationHost, agent.registrationPort, "TCP", "network"]
        ];
    }
    function renderStatus() {
        const data = state.payload;
        let tone = "unknown", label = "Agent'a bağlanılıyor", detail = "İlk durum bilgisi bekleniyor";
        if (state.stale) {
            tone = "down"; label = "Agent bağlantısı kesildi";
            detail = data ? "Son alınan veriler gösteriliyor" : "Durum bilgisi alınamadı";
        } else if (data) {
            if (data.state === "DRAINING") { tone = "warning"; label = "Agent kapanıyor"; detail = "Aktif bağlantılar tamamlanıyor"; }
            else if (!data.listening || !data.accepting) { tone = "warning"; label = "Agent trafiğe hazır değil"; detail = `Durum: ${data.state || "Bilinmiyor"}`; }
            else if (data.agent?.registrationEnabled && !data.registrationListening) { tone = "warning"; label = "Kayıt servisi kullanılamıyor"; detail = "Yeni instance kayıtları kabul edilemiyor"; }
            else if (!data.totalInstances) { tone = "warning"; label = "Instance bekleniyor"; detail = "Henüz kayıtlı bir cache instance'ı yok"; }
            else if (data.healthyInstances < data.totalInstances) { tone = data.healthyInstances ? "warning" : "down"; label = "Cluster kontrol gerektiriyor"; detail = `${fmt(data.totalInstances - data.healthyInstances)} instance sağlıklı değil`; }
            else { tone = ""; label = "Tüm sistemler çalışıyor"; detail = `${fmt(data.healthyInstances)} instance sağlıklı · Agent bağlantı kabul ediyor`; }
        }
        $("system-status").className = `system-status ${tone}`;
        text("system-status-label", label);
        text("system-status-detail", detail);
        text("sidebar-agent-state", state.stale ? "Bağlantı kesildi" : data ? (data.accepting ? "Trafiğe hazır" : "Trafiğe hazır değil") : "Bağlantı bekleniyor");
        $("sidebar-status-dot").className = `dot ${tone}`;
        $("agent-ready-tag").className = `tag ${tone === "unknown" ? "neutral" : tone}`;
        text("agent-ready-tag", state.stale ? "Çevrimdışı" : data?.accepting ? "Hazır" : "Bekliyor");
        text("footer-status", state.stale ? "Veriler güncel olmayabilir" : data ? `Son senkronizasyon ${date(data.now, true)}` : "Durum bilgisi bekleniyor");
        document.querySelector(".local-label .dot").className = `dot ${tone}`;
    }
    function renderSummary(data) {
        const total = number(data.totalInstances), healthy = number(data.healthyInstances);
        text("healthy-instances", fmt(healthy)); text("total-instances", `/ ${fmt(total)}`);
        text("health-tag", total ? `%${Math.round(healthy / total * 100)}` : "Kayıt yok");
        $("health-tag").className = `tag ${!total ? "neutral" : healthy < total ? "warning" : ""}`;
        $("health-meter").style.width = `${total ? Math.min(100, healthy / total * 100) : 0}%`;
        text("health-caption", total ? `${fmt(total - healthy)} sorunlu veya bekleyen` : "Instance kaydı bekleniyor");
        text("active-connections", fmt(data.activeConnections));
        text("connection-summary", `${fmt(data.totalConnections)} toplam · ${fmt(data.pendingConnections)} bekleyen`);
        text("total-traffic", bytes(number(data.bytesIn) + number(data.bytesOut)));
        text("bytes-in", bytes(data.bytesIn)); text("bytes-out", bytes(data.bytesOut));
        text("uptime", duration(data.uptimeSeconds)); text("started-at", `${date(data.startedAt)} başlangıç`);
        text("nav-instance-count", fmt(total)); text("instance-count", fmt(total));
        text("instance-health-summary", `${fmt(healthy)} / ${fmt(total)} sağlıklı`);
        text("last-updated", date(data.now, true));
        const endpoints = agentEndpoints(data).map(values => endpointRow(...values));
        endpoints.forEach((row, i) => keyedButtons(row, `agent:${i}`));
        preserveFocus($("agent-endpoints"), endpoints);
        const agent = data.agent || {};
        text("selection-policy", agent.selectionPolicy === "RR" ? "Round robin" : agent.selectionPolicy === "LEAST_CONN" ? "En az bağlantı" : agent.selectionPolicy || "—");
        text("connection-limit", agent.maxConnections == null ? "—" : fmt(agent.maxConnections));
        text("health-interval", agent.healthIntervalMillis == null ? "—" : `${fmt(agent.healthIntervalMillis / 1000)} saniye`);
    }
    function renderNodes() {
        const nodes = list(state.payload?.instances);
        text("filter-all-count", nodes.length);
        text("filter-up-count", nodes.filter(node => node.state === "UP").length);
        text("filter-issue-count", nodes.filter(node => node.state !== "UP").length);
        const matching = nodes.filter(node => {
            const matchesState = state.nodeFilter === "ALL" || (state.nodeFilter === "UP" ? node.state === "UP" : node.state !== "UP");
            return matchesState && [node.nodeId, node.address, node.host, node.cachePort, node.httpPort, node.replicationHost, node.replicationPort]
                .join(" ").toLocaleLowerCase("tr-TR").includes(state.search);
        });
        const maxBytes = Math.max(1, ...nodes.map(node => number(node.bytesIn) + number(node.bytesOut)));
        const rows = matching.map(node => {
            const row = el("tr");
            const identity = el("button", "node-identity");
            identity.dataset.node = node.address;
            identity.setAttribute("aria-label", `${nodeName(node)} detayını aç`);
            const label = el("span", "node-text");
            label.append(el("strong", "", nodeName(node)), el("small", "", node.host || node.address));
            identity.append(icon("server", `node-mark ${node.state === "UP" ? "" : node.state === "DOWN" ? "down" : "unknown"}`), label);
            const connection = el("span", "cell-number", fmt(node.activeConnections));
            connection.append(el("small", "cell-sub", `${fmt(node.totalConnections)} toplam`));
            const traffic = el("div", "transfer-value", bytes(number(node.bytesIn) + number(node.bytesOut)));
            const bar = el("div", "transfer-bar"), fill = el("span");
            fill.style.width = `${(number(node.bytesIn) + number(node.bytesOut)) / maxBytes * 100}%`;
            bar.append(fill); traffic.append(bar);
            const detail = el("button", "detail-button");
            detail.dataset.node = node.address; detail.setAttribute("aria-label", `${nodeName(node)} detayını aç`);
            detail.append(icon("chevron-right"));
            [identity, statusTag(node), portBadge(node.host, node.cachePort), portBadge(node.host, node.httpPort),
                portBadge(node.replicationHost, node.replicationPort), connection, traffic, detail].forEach(content => {
                const cell = el("td"); cell.append(content); row.append(cell);
            });
            keyedButtons(row, node.address);
            return row;
        });
        preserveFocus($("nodes-body"), rows);
        $("nodes-table").hidden = !matching.length;
        $("nodes-empty").hidden = matching.length > 0;
        $("nodes-empty").querySelector("strong").textContent = nodes.length ? "Eşleşen instance bulunamadı" : "Instance bekleniyor";
        $("nodes-empty").querySelector("p").textContent = nodes.length ? "Aramayı veya durum filtresini değiştirin." : "Kaydolan cache instance'ları burada görünecek.";
        text("node-result-count", `${matching.length} / ${nodes.length} instance gösteriliyor`);
    }
    function renderPorts() {
        if (!state.payload) return;
        const groups = [{ name: "Can Cache Agent", subtitle: "Proxy ve yönetim servisleri", ports: agentEndpoints(state.payload), symbol: "network" },
            ...list(state.payload.instances).map(node => ({ name: nodeName(node), subtitle: nodeLabel(node), symbol: "server", ports: [
                ["Cache", node.host, node.cachePort, "TCP"], ["HTTP", node.host, node.httpPort, "HTTP"], ["Replikasyon", node.replicationHost, node.replicationPort, "TCP"]
            ] }))];
        preserveFocus($("port-map"), groups.map((group, index) => {
            const item = el("article", "port-group"), identity = el("div", "port-group-name"), label = el("div");
            label.append(el("strong", "", group.name), el("small", "", group.subtitle));
            identity.append(icon(group.symbol, "agent-card-icon"), label); item.append(identity);
            group.ports.forEach(([name, host, port, protocol]) => {
                const slot = el("div", "port-slot");
                slot.append(el("span", "", `${name} · ${protocol}`), portBadge(host, port), el("small", "", host || "Bildirilmedi")); item.append(slot);
            });
            keyedButtons(item, `ports:${index}`);
            return item;
        }));
    }
    function renderConnections() {
        const records = list(state.payload?.recentConnections);
        const visible = state.view === "overview" ? records.slice(0, 5) : records;
        text("connection-count", records.length);
        $("connections-table").hidden = !visible.length; $("connections-empty").hidden = !!visible.length;
        $("connections-body").replaceChildren(...visible.map(record => {
            const row = el("tr"), route = el("div", "connection-route", record.client || "—"), upstream = el("small");
            upstream.append(icon("arrow-right"), document.createTextNode(record.upstream || "—")); route.append(upstream);
            const milliseconds = number(record.durationMs);
            [route, el("span", "duration-pill", milliseconds < 1000 ? `${fmt(milliseconds)} ms` : duration(milliseconds / 1000)),
                el("span", "", bytes(number(record.bytesIn) + number(record.bytesOut))), el("span", "", date(record.end, true))].forEach(content => {
                const cell = el("td"); cell.append(content); row.append(cell);
            });
            row.title = `Başlangıç: ${date(record.start)} · Bitiş: ${date(record.end)} · Gelen: ${bytes(record.bytesIn)} · Giden: ${bytes(record.bytesOut)}`;
            return row;
        }));
    }
    function eventKind(event) {
        if (/\[(ERR(?:OR)?|WARN)\s*\]|\[HEALTH\].*\bDOWN\b|failed|failure|rejected|unhealthy/i.test(event)) return "ERROR";
        if (/\[REG\]|register|registration/i.test(event)) return "REG";
        return "INFO";
    }
    function renderEvents() {
        const records = list(state.payload?.latestEvents).map(String);
        $("nav-event-dot").hidden = !records.some(event => eventKind(event) === "ERROR");
        const filtered = records.filter(event => state.eventFilter === "ALL" || eventKind(event) === state.eventFilter);
        const visible = state.view === "overview" ? records.slice(0, 5) : filtered;
        $("events-empty").hidden = !!visible.length;
        $("events-list").replaceChildren(...visible.map((event, index) => {
            const kind = eventKind(event), item = el("li", "event-item"), body = el("div", "event-body");
            body.append(el("strong", "", event), el("small", "", index === 0 ? "Gösterilen en yeni olay" : "Önceki olay"));
            item.append(icon(kind === "ERROR" ? "warning" : kind === "REG" ? "server" : "activity", `event-icon ${kind}`), body,
                el("span", "event-label", kind === "ERROR" ? "UYARI" : kind === "REG" ? "KAYIT" : "BİLGİ"));
            return item;
        }));
    }
    function collectTraffic(data) {
        const current = { time: new Date(data.now).getTime(), incoming: number(data.bytesIn), outgoing: number(data.bytesOut), startedAt: data.startedAt };
        if (!Number.isFinite(current.time)) return;
        const previous = state.previous;
        if (previous && (previous.startedAt !== current.startedAt || current.incoming < previous.incoming || current.outgoing < previous.outgoing)) {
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
    function line(values, width, height, ceiling) {
        if (values.length < 2) return "";
        return values.map((value, index) => `${index ? "L" : "M"}${(index / (values.length - 1) * width).toFixed(2)},${(height - 2 - value / ceiling * (height - 5)).toFixed(2)}`).join(" ");
    }
    function renderChart() {
        const last = state.samples.at(-1);
        const samples = state.samples.filter(sample => sample.time >= (last?.time || 0) - state.range * 1000);
        const peak = Math.max(0, ...samples.flatMap(sample => [sample.incoming, sample.outgoing]));
        const ceiling = Math.max(3, peak * 1.15);
        text("rate-in", last ? `${bytes(last.incoming)}/sn` : "—"); text("rate-out", last ? `${bytes(last.outgoing)}/sn` : "—");
        text("chart-peak", `Tepe: ${last ? `${bytes(peak)}/sn` : "—"}`);
        // X positions use actual timestamps, including gaps during pauses or lost connectivity.
        function trafficPath(key) {
            if (samples.length < 2) return "";
            const span = Math.max(1, last.time - samples[0].time);
            return samples.map((sample, index) => `${index ? "L" : "M"}${((sample.time - samples[0].time) / span * 800).toFixed(2)},${(177 - sample[key] / ceiling * 174).toFixed(2)}`).join(" ");
        }
        const incoming = trafficPath("incoming");
        $("traffic-line-in").setAttribute("d", incoming); $("traffic-line-out").setAttribute("d", trafficPath("outgoing"));
        $("traffic-area").setAttribute("d", incoming ? `${incoming} L800,180 L0,180 Z` : "");
        $("chart-empty").hidden = samples.length >= 2;
        $("chart-y-axis").replaceChildren(...[1, 2 / 3, 1 / 3, 0].map(ratio => el("span", "", bytes(ceiling * ratio))));
        $("chart-x-axis").replaceChildren(...[0, 1 / 3, 2 / 3, 1].map(ratio => el("span", "", samples.length >= 2 ? date(samples[0].time + (last.time - samples[0].time) * ratio, true) : "—")));
        text("sample-count", `${samples.length} trafik örneği · bu oturum`);
        const connections = state.samples.slice(-25).map(sample => sample.connections);
        const traffic = state.samples.slice(-25).map(sample => sample.incoming + sample.outgoing);
        $("connections-spark").querySelector("path").setAttribute("d", line(connections, 92, 30, Math.max(1, ...connections)));
        $("traffic-spark").querySelector("path").setAttribute("d", line(traffic, 92, 30, Math.max(1, ...traffic)));
        $("traffic-chart").setAttribute("aria-label", `Trafik grafiği. ${samples.length} örnek. Gelen ${last ? bytes(last.incoming) : "bilinmiyor"}, giden ${last ? bytes(last.outgoing) : "bilinmiyor"} / saniye.`);
    }
    function detailSection(title, children) {
        const section = el("section", "detail-section"); section.append(el("h3", "", title), ...children); return section;
    }
    function renderDetail() {
        const node = list(state.payload?.instances).find(item => item.address === state.dialogAddress);
        if (!node) {
            $("detail-content").replaceChildren(el("p", "detail-error", "Bu instance artık kayıtlı değil. Liste yenilenmiş olabilir."));
            return;
        }
        text("detail-title", nodeName(node));
        const hero = el("div", "detail-hero");
        hero.append(statusTag(node), el("span", "", state.stale ? "Son alınan durum · bağlantı kesildi" : "Cache TCP sağlık kontrolü"));
        const metrics = el("div", "detail-metrics");
        [["Aktif bağlantı", fmt(node.activeConnections)], ["Toplam bağlantı", fmt(node.totalConnections)], ["Gelen veri", bytes(node.bytesIn)], ["Giden veri", bytes(node.bytesOut)]].forEach(([label, value]) => {
            const metric = el("div", "detail-metric"); metric.append(el("span", "", label), el("strong", "", value)); metrics.append(metric);
        });
        const lastCheck = node.lastCheck && new Date(node.lastCheck).getTime() > 0 ? date(node.lastCheck) : "Henüz kontrol edilmedi";
        const rows = [["Cache adresi", node.address], ["Son sağlık kontrolü", lastCheck], ["İlk kayıt", date(node.registeredAt)],
            ["Son kayıt yenileme", date(node.lastRegistration)], ["Kayıt geçerliliği", date(node.registrationExpiresAt)],
            ["Bekleyen bağlantı", fmt(node.pendingConnections)], ["Hata sayısı", fmt(node.errorCount)]].map(([label, value]) => {
            const row = el("div", "detail-row"); row.append(el("span", "", label), el("strong", "", value || "—")); return row;
        });
        const content = [hero, detailSection("Servis portları", [endpointRow("Cache", node.host, node.cachePort, "TCP", "terminal"),
            endpointRow("Uygulama HTTP", node.host, node.httpPort, "HTTP", "grid"), endpointRow("Replikasyon", node.replicationHost, node.replicationPort, "TCP", "network")]),
            detailSection("Bağlantı ve trafik", [metrics]), detailSection("Instance bilgileri", rows)];
        if (node.lastError && node.lastError !== "-") content.push(detailSection("Son hata", [el("p", "detail-error", node.lastError)]));
        content.forEach((section, i) => keyedButtons(section, `detail:${i}`));
        preserveFocus($("detail-content"), content);
    }
    function render() {
        renderStatus();
        if (!state.payload) return;
        renderSummary(state.payload); renderNodes(); renderPorts(); renderConnections(); renderEvents(); renderChart();
        if ($("instance-dialog").open) renderDetail();
    }
    const views = {
        overview: ["Genel bakış", "Cluster genel bakışı", "Tüm instance'larınız, bağlantılarınız ve veri akışınız tek bir yerde."],
        instances: ["Instance'lar", "Cache instance'ları", "Cluster üyelerinin sağlık durumunu, servis portlarını ve trafiğini izleyin."],
        ports: ["Port haritası", "Servislerin bağlantı haritası", "Agent ve uygulama portlarını inceleyin, bağlantı adreslerini tek tıkla kopyalayın."],
        connections: ["Bağlantılar", "Bağlantı hareketleri", "Aktif bağlantı özeti ve son tamamlanan istemci oturumları."],
        events: ["Olay günlüğü", "Agent olay günlüğü", "Kayıt, bağlantı ve hata olaylarını en yeniden eskiye takip edin."]
    };
    const mobileMenu = matchMedia("(max-width: 760px)");
    function syncMenu() {
        $("sidebar").inert = mobileMenu.matches && !$("sidebar").classList.contains("open");
    }
    function closeMenu() {
        if (mobileMenu.matches && $("sidebar").contains(document.activeElement)) $("menu-button").focus();
        $("sidebar").classList.remove("open"); $("sidebar-backdrop").hidden = true;
        $("menu-button").setAttribute("aria-expanded", "false");
        syncMenu();
    }
    function setView() {
        const hash = location.hash.slice(1);
        state.view = Object.hasOwn(views, hash) ? hash : "overview";
        const [breadcrumb, title, description] = views[state.view];
        text("breadcrumb-current", breadcrumb); text("page-description", description);
        $("page-title").replaceChildren(document.createTextNode(title), el("span", "title-dot", "."));
        document.title = `${breadcrumb} · Can Cache`;
        document.querySelectorAll(".view-section").forEach(section => { section.hidden = !section.dataset.views.split(" ").includes(state.view); });
        document.querySelectorAll(".nav-link").forEach(link => {
            link.classList.toggle("active", link.dataset.view === state.view);
            if (link.dataset.view === state.view) link.setAttribute("aria-current", "page"); else link.removeAttribute("aria-current");
        });
        document.querySelectorAll(".overview-only").forEach(link => { link.hidden = state.view !== "overview"; });
        document.querySelector(".activity-grid").classList.toggle("single-view", state.view !== "overview");
        $("event-filters").hidden = state.view !== "events";
        closeMenu(); renderConnections(); renderEvents();
    }
    function schedule() {
        clearTimeout(state.timer);
        if (state.autoRefresh) state.timer = setTimeout(refresh, REFRESH_MS);
    }
    async function refresh() {
        if (state.loading) return;
        clearTimeout(state.timer); state.loading = true;
        $("refresh-button").disabled = true; $("refresh-button").classList.add("is-spinning");
        const controller = new AbortController(), timeout = setTimeout(() => controller.abort(), 5000);
        try {
            const response = await fetch("/agent/instances", { cache: "no-store", signal: controller.signal, headers: { Accept: "application/json" } });
            if (!response.ok) throw new Error(`HTTP ${response.status}`);
            const data = await response.json();
            if (!data || !Array.isArray(data.instances) || !data.now) throw new Error("Geçersiz durum yanıtı");
            collectTraffic(data); state.payload = data; state.stale = false;
            $("error-banner").hidden = true; $("export-button").disabled = false; render();
        } catch (error) {
            state.stale = true; $("error-banner").hidden = false;
            text("error-message", `${error.name === "AbortError" ? "İstek zaman aşımına uğradı." : "Durum bilgisi alınamadı."} ${state.payload ? "Son alınan veriler gösteriliyor." : "Agent bağlantısını kontrol edin."}`);
            renderStatus();
            if ($("instance-dialog").open) renderDetail();
        } finally {
            clearTimeout(timeout); state.loading = false;
            $("refresh-button").disabled = false; $("refresh-button").classList.remove("is-spinning"); schedule();
        }
    }
    function toast(message) {
        clearTimeout(state.toastTimer); text("toast-message", message); $("toast").hidden = false;
        state.toastTimer = setTimeout(() => { $("toast").hidden = true; }, 2800);
    }
    async function copy(value) {
        try {
            if (navigator.clipboard && window.isSecureContext) await navigator.clipboard.writeText(value);
            else {
                const input = el("textarea"); input.value = value;
                input.style.cssText = "position:fixed;opacity:0;inset:0;width:1px;height:1px";
                const active = document.activeElement;
                ($("instance-dialog").open ? $("instance-dialog") : document.body).append(input);
                input.select(); const success = document.execCommand("copy"); input.remove(); active?.focus({ preventScroll: true });
                if (!success) throw new Error("Clipboard unavailable");
            }
            toast(`${value} kopyalandı`);
        } catch { toast("Kopyalanamadı. Adresi seçerek kopyalayabilirsiniz."); }
    }
    function setTheme(theme) {
        document.documentElement.dataset.theme = theme;
        $("theme-button").replaceChildren(icon(theme === "dark" ? "sun" : "moon"));
        $("theme-button").setAttribute("aria-label", theme === "dark" ? "Açık temaya geç" : "Koyu temaya geç");
        document.querySelector('meta[name="theme-color"]').content = theme === "dark" ? "#121623" : "#f6f7fb";
    }
    try { setTheme(localStorage.getItem("can-cache-agent-theme") === "dark" ? "dark" : "light"); } catch { setTheme("light"); }
    $("theme-button").addEventListener("click", () => {
        const theme = document.documentElement.dataset.theme === "dark" ? "light" : "dark";
        setTheme(theme); try { localStorage.setItem("can-cache-agent-theme", theme); } catch { /* Browser storage can be disabled. */ }
    });
    $("refresh-button").addEventListener("click", refresh);
    $("error-retry-button").addEventListener("click", refresh);
    $("auto-refresh-button").addEventListener("click", () => {
        state.autoRefresh = !state.autoRefresh;
        $("auto-refresh-button").setAttribute("aria-pressed", String(state.autoRefresh));
        $("auto-refresh-button").classList.toggle("paused", !state.autoRefresh);
        text("auto-refresh-label", state.autoRefresh ? "Canlı" : "Duraklatıldı");
        $("auto-refresh-icon").replaceChildren(...icon(state.autoRefresh ? "pause" : "play").childNodes);
        text("next-refresh", state.autoRefresh ? "3 saniyede bir yenilenir" : "Otomatik yenileme duraklatıldı");
        if (state.autoRefresh) refresh(); else clearTimeout(state.timer);
    });
    $("node-search").addEventListener("input", event => { state.search = event.target.value.trim().toLocaleLowerCase("tr-TR"); renderNodes(); });
    document.addEventListener("click", event => {
        const target = event.target.closest("button");
        if (!target) return;
        if (target.dataset.copy) copy(target.dataset.copy);
        if (target.dataset.node) {
            state.dialogOpenerKey = target.dataset.focusKey;
            state.dialogAddress = target.dataset.node; renderDetail(); $("instance-dialog").showModal();
        }
        for (const [attribute, property, callback] of [["nodeFilter", "nodeFilter", renderNodes], ["eventFilter", "eventFilter", renderEvents], ["range", "range", renderChart]]) {
            if (target.dataset[attribute] === undefined) continue;
            state[property] = property === "range" ? Number(target.dataset[attribute]) : target.dataset[attribute];
            document.querySelectorAll(property === "range" ? "[data-range]" : property === "nodeFilter" ? "[data-node-filter]" : "[data-event-filter]").forEach(button => {
                const selected = button === target; button.classList.toggle("selected", selected); button.setAttribute("aria-pressed", String(selected));
            });
            callback();
        }
    });
    $("detail-close").addEventListener("click", () => $("instance-dialog").close());
    $("instance-dialog").addEventListener("close", () => {
        const opener = Array.from($("nodes-body").querySelectorAll("[data-focus-key]")).find(button => button.dataset.focusKey === state.dialogOpenerKey);
        (opener || $("main-content")).focus({ preventScroll: true });
    });
    $("instance-dialog").addEventListener("click", event => {
        const bounds = $("instance-dialog").getBoundingClientRect();
        if (event.target === $("instance-dialog") && (event.clientX < bounds.left || event.clientX > bounds.right)) $("instance-dialog").close();
    });
    $("menu-button").addEventListener("click", () => {
        const open = !$("sidebar").classList.contains("open");
        $("sidebar").classList.toggle("open", open); $("sidebar-backdrop").hidden = !open;
        $("menu-button").setAttribute("aria-expanded", String(open));
        syncMenu();
        if (open) document.querySelector(".nav-link.active").focus();
    });
    $("sidebar-backdrop").addEventListener("click", closeMenu);
    mobileMenu.addEventListener("change", () => { closeMenu(); syncMenu(); });
    $("main-content").tabIndex = -1;
    document.querySelector(".skip-link").addEventListener("click", event => { event.preventDefault(); $("main-content").focus(); });
    document.querySelectorAll(".nav-link, .brand").forEach(link => link.addEventListener("click", closeMenu));
    document.addEventListener("keydown", event => {
        if (event.key === "Escape") closeMenu();
        if (event.key === "/" && !event.ctrlKey && !event.metaKey && !event.altKey && !$("instance-dialog").open && !event.target.matches("input,textarea,[contenteditable=true]")) {
            event.preventDefault(); if (!["overview", "instances"].includes(state.view)) { location.hash = "instances"; setView(); }
            $("node-search").focus();
        }
    });
    $("export-button").addEventListener("click", () => {
        if (!state.payload) return;
        const snapshot = { ...state.payload, report: { exportedAt: new Date().toISOString(), stale: state.stale, source: location.origin } };
        const url = URL.createObjectURL(new Blob([JSON.stringify(snapshot, null, 2)], { type: "application/json" }));
        const link = el("a"); link.href = url; link.download = `can-cache-rapor-${new Date().toISOString().replace(/[:.]/g, "-")}.json`;
        document.body.append(link); link.click(); link.remove(); setTimeout(() => URL.revokeObjectURL(url), 1000); toast("Durum raporu indirildi");
    });
    window.addEventListener("hashchange", setView);
    window.addEventListener("online", () => { if (state.autoRefresh) refresh(); });
    setView(); refresh();
})();
