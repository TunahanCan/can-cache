import { $, text, el } from "../modules/components.js";
import { bytes, date } from "../modules/format.js";

function line(values, width, height, ceiling) {
    if (values.length < 2) return "";
    return values.map((value, index) => `${index ? "L" : "M"}${(index / (values.length - 1) * width).toFixed(2)},${(height - 2 - value / ceiling * (height - 5)).toFixed(2)}`).join(" ");
}
export function renderChart(state) {
    const last = state.samples.at(-1);
    const samples = state.samples.filter(sample => sample.time >= (last?.time || 0) - state.range * 1000);
    const peak = Math.max(0, ...samples.flatMap(sample => [sample.incoming, sample.outgoing]));
    const ceiling = Math.max(3, peak * 1.15);
    text("rate-in", last ? `${bytes(last.incoming)}/sn` : "—"); text("rate-out", last ? `${bytes(last.outgoing)}/sn` : "—");
    text("chart-peak", `Tepe: ${last ? `${bytes(peak)}/sn` : "—"}`);
    // X positions use actual timestamps, including gaps during pauses or lost connectivity.
    function trafficPath(key) {
        if (samples.length < 2) return "";
        const span = Math.max(1, last.time - samples[0].time);
        return samples.map((sample, index) => `${index ? "L" : "M"}${((sample.time - samples[0].time) / span * 800).toFixed(2)},${(177 - sample[key] / ceiling * 174).toFixed(2)}`).join(" ");
    }
    const incoming = trafficPath("incoming");
    $("traffic-line-in").setAttribute("d", incoming); $("traffic-line-out").setAttribute("d", trafficPath("outgoing"));
    $("traffic-area").setAttribute("d", incoming ? `${incoming} L800,180 L0,180 Z` : "");
    $("chart-empty").hidden = samples.length >= 2;
    $("chart-y-axis").replaceChildren(...[1, 2 / 3, 1 / 3, 0].map(ratio => el("span", "", bytes(ceiling * ratio))));
    $("chart-x-axis").replaceChildren(...[0, 1 / 3, 2 / 3, 1].map(ratio => el("span", "", samples.length >= 2 ? date(samples[0].time + (last.time - samples[0].time) * ratio, true) : "—")));
    text("sample-count", `${samples.length} trafik örneği · bu oturum`);
    const connections = state.samples.slice(-25).map(sample => sample.connections);
    const traffic = state.samples.slice(-25).map(sample => sample.incoming + sample.outgoing);
    $("connections-spark").querySelector("path").setAttribute("d", line(connections, 92, 30, Math.max(1, ...connections)));
    $("traffic-spark").querySelector("path").setAttribute("d", line(traffic, 92, 30, Math.max(1, ...traffic)));
    $("traffic-chart").setAttribute("aria-label", `Trafik grafiği. ${samples.length} örnek. Gelen ${last ? bytes(last.incoming) : "bilinmiyor"}, giden ${last ? bytes(last.outgoing) : "bilinmiyor"} / saniye.`);
}
