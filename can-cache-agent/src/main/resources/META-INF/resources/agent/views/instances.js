import { $, text, el, icon, statusTag, portBadge, keyedButtons, preserveFocus } from "../modules/components.js";
import { number, fmt, list, bytes, nodeName } from "../modules/format.js";
import { sortNodes } from "../modules/comparison.js";

export function renderNodes(state) {
    const nodes = list(state.payload?.instances);
    text("filter-all-count", nodes.length);
    text("filter-up-count", nodes.filter(node => node.state === "UP").length);
    text("filter-issue-count", nodes.filter(node => node.state !== "UP").length);
    const matching = sortNodes(nodes.filter(node => {
        const matchesState = state.nodeFilter === "ALL" || (state.nodeFilter === "UP" ? node.state === "UP" : node.state !== "UP");
        return matchesState && [node.nodeId, node.address, node.host, node.cachePort, node.httpPort, node.replicationHost, node.replicationPort]
            .join(" ").toLocaleLowerCase("tr-TR").includes(state.search);
    }), state.nodeSort);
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
        const compare = el("button", "detail-button comparison-shortcut");
        const selected = state.comparison.selected.includes(node.address);
        compare.dataset.compareNode = node.address; compare.dataset.openComparison = "true";
        compare.title = selected ? "Karşılaştırmayı aç" : "Karşılaştırmaya ekle";
        compare.setAttribute("aria-label", `${nodeName(node)} ${compare.title.toLocaleLowerCase("tr-TR")}`);
        compare.append(icon("chart"));
        compare.disabled = !selected && state.comparison.selected.length >= 4;
        const actions = el("div", "node-row-actions"); actions.append(compare, detail);
        [identity, statusTag(node), portBadge(node.host, node.cachePort), portBadge(node.host, node.httpPort),
            portBadge(node.replicationHost, node.replicationPort), connection, traffic, actions].forEach(content => {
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
