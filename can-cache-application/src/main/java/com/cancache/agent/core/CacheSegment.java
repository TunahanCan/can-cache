package com.cancache.agent.core;

import com.cancache.agent.core.model.CacheValue;
import com.cancache.agent.core.model.CasDecision;
import com.cancache.agent.core.model.CasResult;

import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiConsumer;

/**
 * Önbellek kapasitesini parçalara ayırarak eşzamanlı erişimi azaltan segment
 * yapısıdır. Her segment LRU erişim sırası izleyen bir {@link LinkedHashMap}
 * ve seçilen tahliye politikasını kullanarak anahtarların kabul edilmesi ya da
 * silinmesini kontrol eder.
 */
final class CacheSegment<K>
{
    private final ReentrantLock lock = new ReentrantLock();
    private final int capacity;
    private final LinkedHashMap<K, CacheValue> map =
            new LinkedHashMap<>(16, 0.75f, true);
    private final ExpirationIndex<K> expirations = new ExpirationIndex<>();
    private final EvictionPolicy<K> policy;
    private final CacheEngine.RemovalListener<K> removalListener;

    CacheSegment(int capacity, EvictionPolicy<K> policy, CacheEngine.RemovalListener<K> removalListener)
    {
        this.capacity = capacity;
        this.policy = Objects.requireNonNull(policy);
        this.removalListener = removalListener;
    }

    CacheValue get(K key) {
        lock.lock();
        try {
            CacheValue v = map.get(key);
            if (v != null) policy.recordAccess(key);
            return v;
        }
        finally { lock.unlock(); }
    }
    boolean put(K key, CacheValue v) {
        return putInternal(key, v, false);
    }

    boolean putForce(K key, CacheValue v) {
        return putInternal(key, v, true);
    }

    boolean putIf(K key, CacheValue value, java.util.function.Predicate<CacheValue> predicate) {
        lock.lock();
        try {
            CacheValue existing = map.get(key);
            if (!predicate.test(existing)) return false;
            return putInternal(key, value, false);
        } finally { lock.unlock(); }
    }

    private boolean putInternal(K key, CacheValue v, boolean force) {
        lock.lock();
        try {
            CacheValue existing = map.get(key);
            policy.recordAccess(key);
            if (existing != null) {
                map.put(key, v);
                expirations.update(key, v.expireAtMillis());
                return true;
            }

            if (!force) {
                EvictionPolicy.AdmissionDecision<K> decision = policy.admit(key, map, capacity);
                if (!decision.shouldAdmit()) {
                    return false;
                }
                K victim = decision.evictKey();
                if (victim != null && map.remove(victim) != null) {
                    expirations.remove(victim);
                    policy.onRemove(victim);
                    notifyRemoval(victim);
                }
            } else {
                while (map.size() >= capacity) {
                    Iterator<Map.Entry<K, CacheValue>> it = map.entrySet().iterator();
                    if (!it.hasNext()) {
                        break;
                    }
                    K victim = it.next().getKey();
                    it.remove();
                    expirations.remove(victim);
                    policy.onRemove(victim);
                    notifyRemoval(victim);
                }
            }

            map.put(key, v);
            expirations.update(key, v.expireAtMillis());
            return true;
        } finally { lock.unlock(); }
    }
    CacheValue remove(K key) {
        lock.lock();
        try {
            CacheValue removed = map.remove(key);
            if (removed != null) {
                expirations.remove(key);
                policy.onRemove(key);
                notifyRemoval(key);
            }
            return removed;
        }
        finally { lock.unlock(); }
    }

    boolean removeIfMatches(K key, long expireAtMillis) {
        lock.lock();
        try {
            CacheValue existing = map.get(key);
            if (existing == null || existing.expireAtMillis() != expireAtMillis) {
                return false;
            }
            map.remove(key);
            expirations.remove(key);
            policy.onRemove(key);
            notifyRemoval(key);
            return true;
        } finally {
            lock.unlock();
        }
    }

    CasResult compareAndSwap(K key, java.util.function.Function<CacheValue, CasDecision> decisionFn) {
        lock.lock();
        try {
            CacheValue existing = map.get(key);
            CasDecision decision = decisionFn.apply(existing);
            if (decision == null) {
                return new CasResult(false, null);
            }
            if (existing != null && decision.recordAccess()) {
                policy.recordAccess(key);
            }
            if (decision.removeExisting() && existing != null) {
                if (map.remove(key) != null) {
                    expirations.remove(key);
                    policy.onRemove(key);
                    if (decision.notifyRemoval()) {
                        notifyRemoval(key);
                    }
                }
                existing = null;
            }
            if (decision.success() && decision.newValue() != null) {
                map.put(key, decision.newValue());
                expirations.update(key, decision.newValue().expireAtMillis());
            }
            return new CasResult(decision.success(), decision.newValue());
        } finally {
            lock.unlock();
        }
    }
    int size() {
        lock.lock(); try { return map.size(); } finally { lock.unlock(); }
    }

    int expirationEntryCount() {
        lock.lock(); try { return expirations.size(); } finally { lock.unlock(); }
    }

    int expireEntries(long now) {
        lock.lock();
        try {
            int removed = 0;
            K key;
            while ((key = expirations.pollExpired(now)) != null) {
                if (map.remove(key) != null) {
                    policy.onRemove(key);
                    removed++;
                    // The deadline is already removed, so a listener may safely
                    // reinsert this key without the old expiry deleting it.
                    notifyRemoval(key);
                }
            }
            return removed;
        } finally {
            lock.unlock();
        }
    }

    void forEach(BiConsumer<K, CacheValue> consumer) {
        Map<K, CacheValue> snapshot;
        lock.lock();
        try {
            snapshot = new LinkedHashMap<>(map);
        } finally {
            lock.unlock();
        }
        snapshot.forEach(consumer);
    }

    private void notifyRemoval(K key) {
        if (removalListener != null) {
            removalListener.onRemoval(key);
        }
    }

    void clear() {
        lock.lock();
        try {
            if (map.isEmpty()) {
                expirations.clear();
                return;
            }
            for (K key : map.keySet()) {
                policy.onRemove(key);
            }
            map.clear();
            expirations.clear();
        } finally {
            lock.unlock();
        }
    }
}
