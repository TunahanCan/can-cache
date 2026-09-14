import { $, text, el, statusTag, endpointRow, keyedButtons, preserveFocus } from "../modules/components.js";
import { fmt, list, bytes, date, nodeName } from "../modules/format.js";

function detailSection(title, children) {
    const section = el("section", "detail-section"); section.append(el("h3", "", title), ...children); return section;
}
export function renderDetail(state) {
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
