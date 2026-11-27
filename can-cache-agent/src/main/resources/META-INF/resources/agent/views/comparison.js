import { $, text, el, icon, preserveFocus } from "../modules/components.js";
import { list, number, fmt, bytes, date, nodeName, nodeLabel, nodeTone } from "../modules/format.js";
import { COMPARISON_COLORS, comparisonWindow, comparisonSeries, sortNodes } from "../modules/comparison.js";

function swatch(index) {
    const item = el("i", "comparison-swatch");
    item.style.setProperty("--node-color", COMPARISON_COLORS[index]);
    return item;
}

function renderPicker(comparison, nodes) {
    const available = new Map(nodes.map(node => [node.address, node]));
    const choices = [...nodes, ...comparison.selected.filter(address => !available.has(address))
        .map(address => ({ address, missing: true }))];
    const matching = sortNodes(choices).filter(node => [nodeName(node), node.address].join(" ")
        .toLocaleLowerCase("tr-TR").includes(comparison.search));
    const buttons = matching.map(node => {
        const index = comparison.selected.indexOf(node.address), selected = index >= 0;
        const button = el("button", `comparison-option ${selected ? "selected" : ""}`);
        button.type = "button"; button.dataset.compareNode = node.address;
        button.dataset.focusKey = `compare:${node.address}`;
        button.setAttribute("aria-pressed", String(selected));
        button.setAttribute("aria-label", `${nodeName(node)} ${selected ? "karşılaştırmadan çıkar" : "karşılaştırmaya ekle"}`);
        button.disabled = !selected && comparison.selected.length >= 4;
        const mark = el("span", "comparison-check");
        mark.append(selected ? icon("check") : icon("server"));
        if (selected) button.style.setProperty("--node-color", COMPARISON_COLORS[index]);
        const label = el("span", "comparison-option-label");
        label.append(el("strong", "", nodeName(node)), el("small", "", node.address));
        const status = el("span", `comparison-option-status ${nodeTone(node)}`,
            node.missing ? "Listede yok" : nodeLabel(node));
        button.append(mark, label, status);
        return button;
    });
    if (!buttons.length) buttons.push(el("p", "comparison-picker-empty", nodes.length
        ? "Aramanızla eşleşen instance yok." : "Instance kaydı bekleniyor."));
    preserveFocus($("compare-picker"), buttons);
    text("compare-selection-count", `${comparison.selected.length} / 4 seçili`);
    text("compare-node-count", `${nodes.length} instance`);
    text("compare-selection-hint", comparison.selected.length >= 4
        ? "Dört instance seçili. Yeni bir instance eklemek için önce bir seçimi kaldırın."
        : comparison.selected.length < 2 ? "Karşılaştırma için en az iki instance seçin."
            : "İlk iki instance otomatik seçilir. En fazla dört instance karşılaştırabilirsiniz.");
}

function renderObservation(state, window, missing, live) {
    let title = "Yeni ölçüm bekleniyor", detail = "Hız için iki ardışık güncelleme gerekir. İlk örnek birkaç saniye içinde oluşur.", tone = "neutral";
    if (!state.payload) { title = "Durum bilgisi bekleniyor"; detail = "Agent'a bağlanıldığında instance seçimi ve ölçüm başlayacak."; }
    else if (state.stale) { title = "Bağlantı kesildi · geçmiş ölçümler"; detail = "Grafik son alınan verileri gösteriyor. Güncel hızlar bağlantı yeniden kurulunca ölçülecek."; tone = "down"; }
    else if (!state.autoRefresh) { title = "Ölçüm duraklatıldı"; detail = "Geçmiş veriler korunuyor. Canlı yenilemeyi açtığınızda iki yeni güncellemeyle ölçüm devam eder."; }
    else if (state.comparison.selected.length < 2) { title = "En az iki instance seçin"; detail = "Aynı zaman aralığındaki trafik ve bağlantı yükünü yan yana karşılaştırın."; }
    else if (missing) { title = `${missing} seçili instance listede yok`; detail = "Eski ölçümler korunuyor. Instance dönerse yeni bir başlangıç ölçümü alınacak."; tone = "warning"; }
    else if (live) { title = "Karşılaştırma canlı"; detail = "Hızlar son ölçüm aralığının ortalaması; trafik payı ve hata artışları ortak ölçüm döneminden hesaplanır."; tone = "live"; }
    $("compare-observation").className = `comparison-observation ${tone}`;
    text("compare-observation-title", title); text("compare-observation-detail", detail);
    text("compare-coverage", window.aligned.length ? `${fmt(window.seconds)} sn ortak ölçüm` : "Ortak ölçüm yok");
}

function renderComparisonChart(comparison, nodes, window) {
    const byAddress = new Map(nodes.map(node => [node.address, node]));
    const series = comparisonSeries(comparison, window);
    const points = series.flatMap(line => line.segments.flat());
    const peak = Math.max(0, ...points.map(point => point.value)), ceiling = Math.max(3, peak * 1.15);
    $("compare-legend").replaceChildren(...comparison.selected.map((address, index) => {
        const legend = el("span", "comparison-legend-item");
        legend.append(swatch(index), el("span", "", nodeName(byAddress.get(address) || { address })));
        return legend;
    }));
    const paths = [];
    const x = time => ((time - window.start) / (window.end - window.start) * 800).toFixed(2);
    const y = value => (177 - value / ceiling * 174).toFixed(2);
    series.forEach((line, index) => {
        for (const segment of line.segments) {
            const path = document.createElementNS("http://www.w3.org/2000/svg", "path");
            path.setAttribute("d", segment.map((point, i) => `${i ? "L" : "M"}${x(point.time)},${y(point.value)}`).join(" "));
            path.setAttribute("fill", "none"); path.setAttribute("stroke", COMPARISON_COLORS[index]);
            path.setAttribute("stroke-width", "2.3"); path.setAttribute("vector-effect", "non-scaling-stroke");
            path.setAttribute("stroke-dasharray", ["none", "7 4", "3 4", "10 4 2 4"][index]);
            paths.push(path);
            const point = segment.at(-1), dot = document.createElementNS("http://www.w3.org/2000/svg", "circle");
            dot.setAttribute("cx", x(point.time)); dot.setAttribute("cy", y(point.value));
            dot.setAttribute("r", "2.7"); dot.setAttribute("fill", COMPARISON_COLORS[index]); paths.push(dot);
        }
    });
    $("compare-chart-lines").replaceChildren(...paths);
    $("compare-chart-empty").hidden = points.length > 0 && comparison.selected.length >= 2;
    text("compare-chart-empty", comparison.selected.length < 2 ? "En az iki instance seçin." : "Bu aralıkta trafik ölçümü yok.");
    $("compare-y-axis").replaceChildren(...[1, 2 / 3, 1 / 3, 0].map(ratio => el("span", "", points.length ? bytes(ceiling * ratio) : "—")));
    $("compare-x-axis").replaceChildren(...[0, 1 / 3, 2 / 3, 1].map(ratio => el("span", "", window.end && points.length
        ? date(window.start + (window.end - window.start) * ratio, true) : "—")));
    text("compare-chart-caption", `${window.intervals.length} ölçüm aralığı · son ${comparison.range} sn · tepe ${points.length ? `${bytes(peak)}/sn` : "—"}`);
    const direction = { total: "toplam", in: "gelen", out: "giden" }[comparison.direction];
    $("compare-chart").setAttribute("aria-label", `${comparison.selected.length} instance için ${direction} trafik, son ${comparison.range} saniye. ${window.intervals.length} ölçüm aralığı. Tepe ${bytes(peak)} / saniye. Ayrıntılı değerler aşağıdaki tabloda.`);
}

export function renderComparison(state) {
    const comparison = state.comparison, nodes = list(state.payload?.instances), window = comparisonWindow(comparison);
    const byAddress = new Map(nodes.map(node => [node.address, node]));
    const missing = comparison.selected.filter(address => !byAddress.has(address)).length;
    const recent = state.autoRefresh && !state.stale && comparison.latest?.time === comparison.time;
    const live = recent && comparison.selected.length >= 2
        && comparison.selected.every(address => comparison.latest.nodes.has(address));
    renderPicker(comparison, nodes); renderObservation(state, window, missing, live);
    renderComparisonChart(comparison, nodes, window);
    $("compare-export").disabled = !window.aligned.length;
    text("compare-table-caption", window.aligned.length
        ? `Son ${comparison.range} sn içinde ${fmt(window.seconds)} sn ortak ölçüm · ${window.aligned.length} aralık`
        : "Pay ve hata artışları için seçili instance'ların ortak ölçümü bekleniyor.");
    $("compare-body").replaceChildren(...comparison.selected.map((address, index) => {
        const node = byAddress.get(address), total = window.totals.get(address), latest = recent ? comparison.latest.nodes.get(address) : null;
        const row = el("tr"), identity = el("div", "comparison-node");
        const label = el("div");
        label.append(el("strong", "", nodeName(node || { address })), el("small", "", node ? nodeLabel(node) : "Listede yok"));
        identity.append(swatch(index), label);
        const rate = el("div", "comparison-value", latest ? `${bytes(latest.incomingRate)}/sn` : "—");
        rate.append(el("small", "", latest ? `${bytes(latest.outgoingRate)}/sn giden` : "Güncel hız ölçümü yok"));
        const load = el("div", "comparison-value", node ? `${fmt(node.activeConnections)} aktif` : "—");
        load.append(el("small", "", node ? `${fmt(node.pendingConnections)} bekleyen · ${fmt(node.totalConnections)} toplam oturum` : "Güncel bağlantı bilgisi yok"));
        const totalBytes = total.incoming + total.outgoing, share = window.bytes > 0 ? totalBytes / window.bytes * 100 : null;
        const traffic = el("div", "comparison-value", share === null ? "—" : `%${fmt(share)}`);
        const track = el("div", "comparison-share-track"), fill = el("span");
        fill.style.width = `${share ?? 0}%`; fill.style.background = COMPARISON_COLORS[index]; track.append(fill);
        traffic.append(track, el("small", "", window.aligned.length ? `${bytes(totalBytes)} ortak aralıkta` : "Ortak ölçüm yok"));
        const errors = el("div", `comparison-value ${total.errors ? "has-errors" : ""}`, window.aligned.length ? `+${fmt(total.errors)}` : "—");
        errors.append(el("small", "", node ? `${fmt(node.errorCount)} toplam hata` : "Toplam sayaç bilinmiyor"));
        for (const content of [identity, rate, load, traffic, errors]) { const cell = el("td"); cell.append(content); row.append(cell); }
        return row;
    }));
}
