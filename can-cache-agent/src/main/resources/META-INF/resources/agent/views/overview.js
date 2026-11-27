import { $, text, endpointRow, keyedButtons, preserveFocus } from "../modules/components.js";
import { number, fmt, bytes, duration, date } from "../modules/format.js";
import { agentEndpoints, agentReady } from "../modules/model.js";

export function renderStatus(state) {
    const data = state.payload;
    const ready = agentReady(data);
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
    text("monitoring-label", state.stale ? "Bağlantı kesildi" : !state.autoRefresh ? "İzleme duraklatıldı" : data ? "Canlı izleme" : "Bağlanılıyor");
    text("sidebar-agent-state", state.stale ? "Bağlantı kesildi" : data ? (ready ? "Trafiğe hazır" : "Trafiğe hazır değil") : "Bağlantı bekleniyor");
    $("sidebar-status-dot").className = `dot ${tone}`;
    $("agent-ready-tag").className = `tag ${tone === "unknown" ? "neutral" : tone}`;
    text("agent-ready-tag", state.stale ? "Çevrimdışı" : ready ? "Hazır" : "Bekliyor");
    text("footer-status", state.stale ? "Veriler güncel olmayabilir" : data ? `Son senkronizasyon ${date(data.now, true)}` : "Durum bilgisi bekleniyor");
    document.querySelector(".local-label .dot").className = `dot ${!state.autoRefresh && !state.stale ? "unknown" : tone}`;
}
export function renderSummary(data) {
    const total = number(data.totalInstances), healthy = number(data.healthyInstances);
    text("healthy-instances", fmt(healthy)); text("total-instances", `/ ${fmt(total)}`);
    text("health-tag", total ? `%${Math.round(healthy / total * 100)}` : "Kayıt yok");
    $("health-tag").className = `tag ${!total ? "neutral" : healthy < total ? "warning" : ""}`;
    $("health-meter").style.width = `${total ? Math.min(100, healthy / total * 100) : 0}%`;
    text("health-caption", total ? healthy === total ? "Tüm instance’lar sağlıklı" : `${fmt(total - healthy)} sorunlu veya bekleyen` : "Instance kaydı bekleniyor");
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
