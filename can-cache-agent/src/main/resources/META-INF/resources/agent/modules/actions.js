import { $, text, el, icon } from "./components.js";
import { comparisonCsv } from "./comparison.js";

let toastTimer;
function toast(message) {
    clearTimeout(toastTimer); text("toast-message", message); $("toast").hidden = false;
    toastTimer = setTimeout(() => { $("toast").hidden = true; }, 2800);
}
export async function copy(value) {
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
    document.querySelector('meta[name="theme-color"]').content = theme === "dark" ? "#101c25" : "#f5f6f3";
}
export function initializeTheme() {
    try { setTheme(localStorage.getItem("can-cache-agent-theme") === "dark" ? "dark" : "light"); } catch { setTheme("light"); }
    $("theme-button").addEventListener("click", () => {
        const theme = document.documentElement.dataset.theme === "dark" ? "light" : "dark";
        setTheme(theme); try { localStorage.setItem("can-cache-agent-theme", theme); } catch { /* Browser storage can be disabled. */ }
    });
}

export function exportSnapshot(state) {
    if (!state.payload) return;
    const snapshot = { ...state.payload, report: { exportedAt: new Date().toISOString(), stale: state.stale, source: location.origin } };
    const url = URL.createObjectURL(new Blob([JSON.stringify(snapshot, null, 2)], { type: "application/json" }));
    const link = el("a"); link.href = url; link.download = `can-cache-rapor-${new Date().toISOString().replace(/[:.]/g, "-")}.json`;
    document.body.append(link); link.click(); link.remove(); setTimeout(() => URL.revokeObjectURL(url), 1000); toast("Durum raporu indirildi");
}

export function exportComparison(state) {
    const csv = comparisonCsv(state.comparison);
    if (!csv) return;
    const url = URL.createObjectURL(new Blob(["\ufeff", csv], { type: "text/csv;charset=utf-8" }));
    const link = el("a"); link.href = url;
    link.download = `can-cache-karsilastirma-${new Date().toISOString().replace(/[:.]/g, "-")}.csv`;
    document.body.append(link); link.click(); link.remove(); setTimeout(() => URL.revokeObjectURL(url), 1000);
    toast("Ortak ölçüm aralıkları CSV olarak indirildi");
}
