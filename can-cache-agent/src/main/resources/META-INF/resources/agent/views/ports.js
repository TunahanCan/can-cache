import { $, el, icon, portBadge, keyedButtons, preserveFocus } from "../modules/components.js";
import { list, nodeName, nodeLabel } from "../modules/format.js";
import { agentEndpoints } from "../modules/model.js";

export function renderPorts(state) {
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
