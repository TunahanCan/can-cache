/** HTTP adapter. The dashboard and poller never depend on fetch response objects. */
export function createAgentClient({ fetcher = globalThis.fetch.bind(globalThis), timeoutMs = 5000 } = {}) {
    return {
        async getSnapshot() {
            const controller = new AbortController();
            const timeout = setTimeout(() => controller.abort(), timeoutMs);
            try {
                const response = await fetcher("/agent/instances", {
                    cache: "no-store", signal: controller.signal, headers: { Accept: "application/json" }
                });
                if (!response.ok) throw new Error(`HTTP ${response.status}`);
                const data = await response.json();
                if (!data || !Array.isArray(data.instances) || !Number.isFinite(new Date(data.now).getTime()) || !data.now) {
                    throw new Error("Geçersiz durum yanıtı");
                }
                return data;
            } finally {
                clearTimeout(timeout);
            }
        }
    };
}
