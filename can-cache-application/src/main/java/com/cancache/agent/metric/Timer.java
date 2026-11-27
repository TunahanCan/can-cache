package com.cancache.agent.metric;
import java.util.Arrays;

/**
 * Süre ölçümlerini toplayan ve ortalama, yüzdelik dilim gibi istatistikler üreten
 * metrik zamanlayıcısıdır. Sanal reservoir kullanarak p50/p95 değerlerini
 * kestirir ve toplam çağrı sayısı ile minimum/maksimum süreleri saklar.
 */
public class Timer
{
    private final String name;
    private long count;
    private long totalNs;
    private long minNs = Long.MAX_VALUE;
    private long maxNs = Long.MIN_VALUE;

    private final int reservoirSize;
    private final long[] reservoir;
    private int idx;

    public Timer(String name) { this(name, 1024); }
    public Timer(String name, int reservoirSize) {
        this.name = name;
        this.reservoirSize = Math.max(128, reservoirSize);
        this.reservoir = new long[this.reservoirSize];
    }

    public synchronized void record(long durationNs)
    {
        if (durationNs < 0L) return;
        count++;
        totalNs += durationNs;
        if (durationNs < minNs) minNs = durationNs;
        if (durationNs > maxNs) maxNs = durationNs;
        reservoir[idx] = durationNs;
        idx = (idx + 1) % reservoirSize;
    }

    public Sample snapshot()
    {
        long c;
        long t;
        long min;
        long max;
        long[] copy;
        synchronized (this) {
            c = count;
            t = totalNs;
            min = c == 0 ? 0 : minNs;
            max = c == 0 ? 0 : maxNs;
            copy = Arrays.copyOf(reservoir, (int) Math.min(c, reservoirSize));
        }
        double avg = c == 0 ? 0.0 : (double) t / c;
        Arrays.sort(copy);
        long p50 = copy.length == 0 ? 0 : copy[(int) Math.ceil(0.50 * copy.length) - 1];
        long p95 = copy.length == 0 ? 0 : copy[(int) Math.ceil(0.95 * copy.length) - 1];
        return new Sample(name, c, t, avg, min, max, p50, p95);
    }

    /**
     * Anlık metrik değerlerini temsil eden immutable taşıyıcıdır.
     */
    public record Sample(String name, long count, long totalNs, double avgNs,
                         long minNs, long maxNs, long p50Ns, long p95Ns) {}
}
