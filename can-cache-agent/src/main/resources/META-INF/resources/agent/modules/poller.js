/** Single-flight polling with completion-based scheduling and injectable IO. */
export function createPoller({ request, onData, onError, onLoading, intervalMs = 3000,
    timers = {
        setTimeout: (callback, delay) => globalThis.setTimeout(callback, delay),
        clearTimeout: id => globalThis.clearTimeout(id)
    } }) {
    let enabled = true, loading = false, timer = null, disposed = false;
    const cancel = () => { timers.clearTimeout(timer); timer = null; };
    async function refresh() {
        if (loading || disposed) return;
        cancel(); loading = true; onLoading(true);
        try {
            const data = await request();
            if (!disposed) onData(data);
        } catch (error) {
            if (!disposed) onError(error);
        } finally {
            loading = false;
            if (!disposed) {
                onLoading(false);
                if (enabled) timer = timers.setTimeout(refresh, intervalMs);
            }
        }
    }
    return {
        refresh,
        setEnabled(value) {
            enabled = value;
            cancel();
            if (enabled) return refresh();
        },
        dispose() { disposed = true; cancel(); }
    };
}
