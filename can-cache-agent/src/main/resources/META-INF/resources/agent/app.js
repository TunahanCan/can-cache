import { $, text, icon, hydrateIcons } from "./modules/components.js";
import { createAgentClient } from "./modules/api.js";
import { createPoller } from "./modules/poller.js";
import { createDashboardState, collectTraffic, interruptTraffic, eventKind } from "./modules/model.js";
import { list } from "./modules/format.js";
import { createNavigation } from "./modules/navigation.js";
import { copy, exportSnapshot, exportComparison, initializeTheme } from "./modules/actions.js";
import { collectNodeTraffic, interruptComparison, toggleComparisonNode } from "./modules/comparison.js";
import { views, renderView } from "./views/index.js";
import { renderStatus } from "./views/overview.js";
import { renderNodes } from "./views/instances.js";
import { renderEvents } from "./views/activity.js";
import { renderChart } from "./views/chart.js";
import { renderDetail } from "./views/detail.js";
import { renderComparison } from "./views/comparison.js";

// Composition root: adapters, state and view strategies meet only here.
const state = createDashboardState();
const client = createAgentClient();
const dialog = $("instance-dialog");
hydrateIcons();
initializeTheme();
function render() {
    renderView(state);
    if (dialog.open) renderDetail(state);
}
const poller = createPoller({
    request: () => client.getSnapshot(),
    onLoading(loading) {
        $("refresh-button").disabled = loading;
        $("refresh-button").classList.toggle("is-spinning", loading);
        $("refresh-button").setAttribute("aria-busy", String(loading));
    },
    onData(data) {
        collectTraffic(state, data, state.autoRefresh);
        collectNodeTraffic(state.comparison, data, state.autoRefresh);
        state.payload = data; state.stale = false;
        $("error-banner").hidden = true; $("export-button").disabled = false;
        $("nav-event-dot").hidden = !list(data.latestEvents).some(event => eventKind(String(event)) === "ERROR");
        render();
    },
    onError(error) {
        state.stale = true; $("error-banner").hidden = false;
        interruptTraffic(state);
        interruptComparison(state.comparison);
        text("error-message", `${error.name === "AbortError" ? "İstek zaman aşımına uğradı." : "Durum bilgisi alınamadı."} ${state.payload ? "Son alınan veriler gösteriliyor." : "Agent bağlantısını kontrol edin."}`);
        renderStatus(state);
        if (state.view === "overview") renderChart(state);
        if (state.view === "comparison") renderComparison(state);
        if (dialog.open) renderDetail(state);
    }
});
const navigation = createNavigation({ state, views, onChange: render });
$("refresh-button").addEventListener("click", poller.refresh);
$("error-retry-button").addEventListener("click", poller.refresh);
$("export-button").addEventListener("click", () => exportSnapshot(state));
$("compare-export").addEventListener("click", () => exportComparison(state));
$("auto-refresh-button").addEventListener("click", () => {
    state.autoRefresh = !state.autoRefresh;
    interruptTraffic(state);
    interruptComparison(state.comparison);
    $("auto-refresh-button").setAttribute("aria-pressed", String(state.autoRefresh));
    text("auto-refresh-label", state.autoRefresh ? "Canlı" : "Duraklatıldı");
    $("auto-refresh-icon").replaceChildren(...icon(state.autoRefresh ? "pause" : "play").childNodes);
    text("next-refresh", state.autoRefresh ? "3 saniyede bir yenilenir" : "Otomatik yenileme duraklatıldı");
    renderStatus(state);
    if (state.view === "overview") renderChart(state);
    if (state.view === "comparison") renderComparison(state);
    poller.setEnabled(state.autoRefresh);
});
$("node-search").addEventListener("input", event => {
    state.search = event.target.value.trim().toLocaleLowerCase("tr-TR"); renderNodes(state);
});
$("node-sort").addEventListener("change", event => { state.nodeSort = event.target.value; renderNodes(state); });
$("compare-search").addEventListener("input", event => {
    state.comparison.search = event.target.value.trim().toLocaleLowerCase("tr-TR"); renderComparison(state);
});
const filters = [
    { attribute: "nodeFilter", selector: "[data-node-filter]", render: renderNodes },
    { attribute: "eventFilter", selector: "[data-event-filter]", render: renderEvents },
    { attribute: "range", selector: "[data-range]", render: renderChart, parse: Number }
];
document.addEventListener("click", event => {
    const target = event.target.closest("button");
    if (!target) return;
    if (target.dataset.copy) copy(target.dataset.copy);
    if (target.dataset.compareNode) {
        const address = target.dataset.compareNode;
        if (!target.dataset.openComparison || !state.comparison.selected.includes(address)) {
            toggleComparisonNode(state.comparison, address);
        }
        if (target.dataset.openComparison) location.hash = "comparison";
        render();
    }
    for (const [attribute, key, parse] of [["compareRange", "range", Number], ["compareDirection", "direction", String]]) {
        if (target.dataset[attribute] === undefined) continue;
        state.comparison[key] = parse(target.dataset[attribute]);
        const selector = attribute === "compareRange" ? "[data-compare-range]" : "[data-compare-direction]";
        document.querySelectorAll(selector).forEach(button => {
            button.classList.toggle("selected", button === target); button.setAttribute("aria-pressed", String(button === target));
        });
        renderComparison(state);
    }
    if (target.dataset.node) {
        state.dialogOpenerKey = target.dataset.focusKey;
        state.dialogAddress = target.dataset.node;
        renderDetail(state); dialog.showModal();
    }
    for (const filter of filters) {
        if (target.dataset[filter.attribute] === undefined) continue;
        state[filter.attribute] = filter.parse ? filter.parse(target.dataset[filter.attribute]) : target.dataset[filter.attribute];
        document.querySelectorAll(filter.selector).forEach(button => {
            const selected = button === target;
            button.classList.toggle("selected", selected); button.setAttribute("aria-pressed", String(selected));
        });
        filter.render(state);
    }
});
$("detail-close").addEventListener("click", () => dialog.close());
dialog.addEventListener("close", () => {
    const opener = [...$("nodes-body").querySelectorAll("[data-focus-key]")].find(button => button.dataset.focusKey === state.dialogOpenerKey);
    (opener || $("main-content")).focus({ preventScroll: true });
});
dialog.addEventListener("click", event => {
    const bounds = dialog.getBoundingClientRect();
    if (event.target === dialog && (event.clientX < bounds.left || event.clientX > bounds.right || event.clientY < bounds.top || event.clientY > bounds.bottom)) dialog.close();
});
window.addEventListener("online", () => { if (state.autoRefresh) poller.refresh(); });
navigation.start();
poller.refresh();
