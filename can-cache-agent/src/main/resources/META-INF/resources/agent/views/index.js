import { renderSummary, renderStatus } from "./overview.js";
import { renderNodes } from "./instances.js";
import { renderPorts } from "./ports.js";
import { renderConnections, renderEvents } from "./activity.js";
import { renderChart } from "./chart.js";
import { renderComparison } from "./comparison.js";

/** Add a screen here, then give its HTML section the matching data-views key. */
export const views = Object.freeze({
    overview: {
        label: "Genel bakış", title: "Cache'iniz, kontrolünüz altında.",
        description: "Instance sağlığı, canlı trafik ve bağlantılar. Hepsi tek bir bakışta.",
        render: [renderNodes, renderChart, renderConnections, renderEvents]
    },
    instances: {
        label: "Instance'lar", title: "Cache instance’ları",
        description: "Cache instance'larınızın sağlığını, servislerini ve veri akışını izleyin.",
        render: [renderNodes]
    },
    comparison: {
        label: "Karşılaştırma", title: "Trafiğin hangi node’a gittiğini görün.",
        description: "Instance'ları aynı zaman aralığında karşılaştırın. Trafik hızı, bağlantı yükü ve hata artışları.",
        render: [renderComparison]
    },
    ports: {
        label: "Port haritası", title: "Servis ve port haritası",
        description: "Proxy'den replikasyona, tüm bağlantı noktaları. Kopyalayıp bağlanın.",
        render: [renderPorts]
    },
    connections: {
        label: "Bağlantılar", title: "Bağlantı trafiği",
        description: "Aktif bağlantılar ve tamamlanan istemci oturumlarının ayrıntıları.",
        render: [renderConnections]
    },
    events: {
        label: "Olay günlüğü", title: "Olay günlüğü",
        description: "Kayıtlar, sağlık kontrolleri ve uyarılar. En yeni gelişmeler burada.",
        render: [renderEvents]
    }
});

export function renderView(state) {
    renderStatus(state);
    if (!state.payload) {
        if (state.view === "comparison") renderComparison(state);
        return;
    }
    renderSummary(state.payload);
    views[state.view].render.forEach(render => render(state));
}
