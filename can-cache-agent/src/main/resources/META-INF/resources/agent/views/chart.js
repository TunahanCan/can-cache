import { $, text, el } from "../modules/components.js";
import { bytes, date } from "../modules/format.js";
import { trafficWindow } from "../modules/model.js";

function paths(segments, value, start, end, width, height, ceiling, area = false) {
    const x = time => ((time - start) / Math.max(1, end - start) * width).toFixed(2);
    const y = sample => (height - 3 - value(sample) / ceiling * (height - 6)).toFixed(2);
    return segments.map(segment => {
        const first = segment[0], last = segment.at(-1);
        // Each first rate represents its observed interval, including a lone sample.
        const path = `M${x(first.from)},${y(first)} `
            + segment.map(sample => `L${x(sample.time)},${y(sample)}`).join(" ");
        return area ? `${path} L${x(last.time)},${height} L${x(first.from)},${height} Z` : path;
    }).join(" ");
}
export function renderChart(state) {
    const { start, end, samples, segments } = trafficWindow(state);
    const latest = state.autoRefresh && !state.stale && state.latestTraffic?.time === end ? state.latestTraffic : null;
    const peak = Math.max(0, ...samples.flatMap(sample => [sample.incoming, sample.outgoing]));
    const ceiling = Math.max(3, peak * 1.15);
    text("rate-in", latest ? `${bytes(latest.incoming)}/sn` : "—"); text("rate-out", latest ? `${bytes(latest.outgoing)}/sn` : "—");
    text("chart-peak", `Tepe: ${samples.length ? `${bytes(peak)}/sn` : "—"}`);
    $("traffic-line-in").setAttribute("d", paths(segments, sample => sample.incoming, start, end, 800, 180, ceiling));
    $("traffic-line-out").setAttribute("d", paths(segments, sample => sample.outgoing, start, end, 800, 180, ceiling));
    $("traffic-area").setAttribute("d", paths(segments, sample => sample.incoming, start, end, 800, 180, ceiling, true));
    $("chart-empty").hidden = samples.length > 0;
    text("chart-empty", "Bu aralıkta trafik ölçümü yok.");
    $("chart-y-axis").replaceChildren(...[1, 2 / 3, 1 / 3, 0].map(ratio => el("span", "", samples.length ? bytes(ceiling * ratio) : "—")));
    $("chart-x-axis").replaceChildren(...[0, 1 / 3, 2 / 3, 1].map(ratio => el("span", "", samples.length ? date(start + (end - start) * ratio, true) : "—")));
    text("sample-count", `${samples.length} trafik örneği · son ${state.range} sn`);
    for (const [id, value] of [["connections-spark", sample => sample.connections], ["traffic-spark", sample => sample.incoming + sample.outgoing]]) {
        $(id).querySelector("path").setAttribute("d", paths(segments, value, start, end, 92, 30, Math.max(1, ...samples.map(value))));
    }
    $("traffic-chart").setAttribute("aria-label", `Trafik grafiği. ${samples.length} örnek. Kesintiler boşluk olarak gösterilir. Gelen ${latest ? bytes(latest.incoming) : "bilinmiyor"}, giden ${latest ? bytes(latest.outgoing) : "bilinmiyor"} / saniye.`);
}
