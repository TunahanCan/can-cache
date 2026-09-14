import { $, text, el, icon } from "../modules/components.js";
import { number, fmt, list, bytes, duration, date } from "../modules/format.js";
import { eventKind } from "../modules/model.js";

export function renderConnections(state) {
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
export function renderEvents(state) {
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
