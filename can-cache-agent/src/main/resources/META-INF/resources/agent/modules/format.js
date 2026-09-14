export const number = value => Number.isFinite(Number(value)) ? Number(value) : 0;
export const fmt = value => number(value).toLocaleString("tr-TR", { maximumFractionDigits: 1 });
export const list = value => Array.isArray(value) ? value : [];
export function bytes(value) {
    let amount = Math.max(0, number(value));
    const units = ["B", "KB", "MB", "GB", "TB", "PB"];
    let index = 0;
    while (amount >= 1024 && index < units.length - 1) { amount /= 1024; index++; }
    return `${amount.toLocaleString("tr-TR", { maximumFractionDigits: index ? 1 : 0 })} ${units[index]}`;
}
export function duration(seconds) {
    const value = Math.max(0, Math.floor(number(seconds)));
    if (value >= 86400) return `${Math.floor(value / 86400)}g ${Math.floor(value % 86400 / 3600)}sa`;
    if (value >= 3600) return `${Math.floor(value / 3600)}sa ${Math.floor(value % 3600 / 60)}dk`;
    if (value >= 60) return `${Math.floor(value / 60)}dk ${value % 60}sn`;
    return `${value}sn`;
}
export function date(value, timeOnly = false) {
    if (value === null || value === undefined || value === "") return "—";
    const parsed = new Date(value);
    return Number.isNaN(parsed.getTime()) ? "—" : parsed.toLocaleString("tr-TR", timeOnly
        ? { hour: "2-digit", minute: "2-digit", second: "2-digit" }
        : { day: "2-digit", month: "short", hour: "2-digit", minute: "2-digit", second: "2-digit" });
}
export const validPort = value => Number.isInteger(value) && value > 0 && value <= 65535;
export const endpoint = (host, port) => validPort(port) && typeof host === "string" && host.trim()
    ? `${host.includes(":") && !host.startsWith("[") ? `[${host}]` : host}:${port}` : "—";
export const nodeName = node => node.nodeId || node.address || "Bilinmeyen instance";
export const nodeTone = node => node.state === "UP" ? "" : node.state === "DOWN" ? "down" : "neutral";
export const nodeLabel = node => node.state === "UP" ? "Sağlıklı" : node.state === "DOWN" ? "Sorunlu" : "Bekleniyor";
