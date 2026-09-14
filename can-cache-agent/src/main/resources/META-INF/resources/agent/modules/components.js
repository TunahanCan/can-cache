import { endpoint, nodeTone, nodeLabel } from "./format.js";

export const $ = id => document.getElementById(id);
export const text = (id, value) => { $(id).textContent = value; };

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
export function el(tag, className = "", text) {
    const item = document.createElement(tag);
    item.className = className;
    if (text !== undefined) item.textContent = String(text);
    return item;
}
export function icon(name, className = "") {
    const item = el("span", className);
    item.dataset.icon = name;
    // Only the constant icon dictionary is interpreted as markup. API values use textContent.
    item.innerHTML = `<svg viewBox="0 0 24 24" aria-hidden="true">${paths[name] || paths.info}</svg>`;
    return item;
}
export function hydrateIcons() {
    document.querySelectorAll("[data-icon]").forEach(item => item.replaceChildren(...icon(item.dataset.icon).childNodes));
}
export function statusTag(node) {
    const tag = el("span", `tag ${nodeTone(node)}`);
    tag.append(el("i", `dot ${node.state === "UP" ? "" : node.state === "DOWN" ? "down" : "unknown"}`), document.createTextNode(nodeLabel(node)));
    return tag;
}
export function copyButton(value, label, className = "icon-button") {
    const button = el("button", className, label);
    button.type = "button";
    button.dataset.copy = value;
    button.title = `${value} adresini kopyala`;
    button.setAttribute("aria-label", button.title);
    button.append(icon("copy"));
    return button;
}
export function portBadge(host, port) {
    const address = endpoint(host, port);
    return address !== "—" ? copyButton(address, port, "port-badge") : el("span", "unknown-value", "—");
}
export function endpointRow(label, host, port, protocol, symbol) {
    const row = el("div", "endpoint-row");
    const content = el("div", "endpoint-text");
    const address = endpoint(host, port);
    content.append(el("small", "", label), el("code", "", address));
    content.title = address;
    row.append(icon(symbol, "endpoint-symbol"), content, el("span", "protocol-tag", protocol));
    if (address !== "—") row.append(copyButton(address));
    return row;
}
export function preserveFocus(container, children) {
    const active = document.activeElement;
    const key = container.contains(active) ? active.dataset.focusKey : null;
    container.replaceChildren(...children);
    if (key) Array.from(container.querySelectorAll("[data-focus-key]")).find(item => item.dataset.focusKey === key)?.focus({ preventScroll: true });
}
export function keyedButtons(container, prefix) {
    container.querySelectorAll("button").forEach((button, i) => { button.dataset.focusKey = `${prefix}:${i}`; });
}
