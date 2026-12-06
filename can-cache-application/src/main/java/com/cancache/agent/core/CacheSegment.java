package com.cancache.agent.core;

import com.cancache.agent.core.model.CacheValue;
import com.cancache.agent.core.model.CasDecision;
import com.cancache.agent.core.model.CasResult;

import java.util.ArrayList;
import java.util.List;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiConsumer;
import java.util.function.Predicate;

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
    enum Removal { EXPLICIT, EVICTION, EXPIRATION, FLUSH }

    private final BiConsumer<K, Removal> removalListener;

    CacheSegment(int capacity, EvictionPolicy<K> policy, BiConsumer<K, Removal> removalListener) {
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
    boolean put(K key, CacheValue value) {
        return putInternal(key, value, false, null);
    }

    boolean putForce(K key, CacheValue value) {
        return putInternal(key, value, true, null);
    }

    boolean putForceIf(K key, CacheValue value, Predicate<CacheValue> predicate) {
        return putInternal(key, value, true, predicate);
    }

    boolean putIf(K key, CacheValue value, Predicate<CacheValue> predicate) {
        return putInternal(key, value, false, predicate);
    }

    private boolean putInternal(K key, CacheValue value, boolean force, Predicate<CacheValue> predicate) {
        K evicted = null;
        lock.lock();
        try {
            CacheValue existing = map.get(key);
            if (predicate != null && !predicate.test(existing)) return false;
            policy.recordAccess(key);
            if (existing == null) {
                K victim;
                if (force) {
                    victim = map.size() >= capacity ? map.firstEntry().getKey() : null;
                } else {
                    EvictionPolicy.AdmissionDecision<K> decision = policy.admit(key, map, capacity);
                    if (!decision.shouldAdmit()) return false;
                    victim = decision.evictKey();
                }
                if (victim != null && removeLocked(victim) != null) evicted = victim;
            }
            map.put(key, value);
            expirations.update(key, value.expireAtMillis());
        } finally {
            lock.unlock();
        }
        if (evicted != null) notifyRemoval(evicted, Removal.EVICTION);
        return true;
    }

    CacheValue remove(K key) {
        CacheValue removed;
        lock.lock();
        try {
            removed = removeLocked(key);
        } finally {
            lock.unlock();
        }
        if (removed != null) notifyRemoval(key, Removal.EXPLICIT);
        return removed;
    }

    boolean removeIfMatches(K key, long expireAtMillis) {
        return removeMatching(key, existing -> existing.expireAtMillis() == expireAtMillis, Removal.EXPIRATION);
    }

    boolean removeExpired(K key, CacheValue observed) {
        return removeMatching(key, existing -> existing == observed, Removal.EXPIRATION);
    }

    boolean removeMatching(K key, Predicate<CacheValue> predicate, Removal reason) {
        lock.lock();
        try {
            CacheValue existing = map.get(key);
            if (existing == null || !predicate.test(existing)) return false;
            removeLocked(key);
        } finally {
            lock.unlock();
        }
        notifyRemoval(key, reason);
        return true;
    }

    private CacheValue removeLocked(K key) {
        CacheValue removed = map.remove(key);
        if (removed != null) {
            expirations.remove(key);
            policy.onRemove(key);
        }
        return removed;
    }

    CasResult compareAndSwap(K key, java.util.function.Function<CacheValue, CasDecision> decisionFn) {
        boolean notify = false;
        CasResult result;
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
                notify = removeLocked(key) != null && decision.notifyRemoval();
            }
            if (decision.success() && decision.newValue() != null) {
                map.put(key, decision.newValue());
                expirations.update(key, decision.newValue().expireAtMillis());
            }
            result = new CasResult(decision.success(), decision.newValue());
        } finally {
            lock.unlock();
        }
        if (notify) notifyRemoval(key, Removal.EXPIRATION);
        return result;
    }
    int size() {
        lock.lock(); try { return map.size(); } finally { lock.unlock(); }
    }

    int countMatching(Predicate<CacheValue> predicate) {
        lock.lock();
        try {
            int count = 0;
            for (CacheValue value : map.values()) {
                if (predicate.test(value)) count++;
            }
            return count;
        } finally {
            lock.unlock();
        }
    }

    int expirationEntryCount() {
        lock.lock(); try { return expirations.size(); } finally { lock.unlock(); }
    }

    int expireEntries(long now) {
        List<K> removed = new ArrayList<>();
        lock.lock();
        try {
            K key;
            while ((key = expirations.pollExpired(now)) != null) {
                if (removeLocked(key) != null) removed.add(key);
            }
        } finally {
            lock.unlock();
        }
        removed.forEach(key -> notifyRemoval(key, Removal.EXPIRATION));
        return removed.size();
    }

    void removeFlushed(Predicate<CacheValue> stale) {
        List<K> removed = new ArrayList<>();
        lock.lock();
        try {
            var iterator = map.entrySet().iterator();
            while (iterator.hasNext()) {
                var entry = iterator.next();
                if (stale.test(entry.getValue())) {
                    K key = entry.getKey();
                    iterator.remove();
                    expirations.remove(key);
                    policy.onRemove(key);
                    removed.add(key);
                }
            }
        } finally {
            lock.unlock();
        }
        removed.forEach(key -> notifyRemoval(key, Removal.FLUSH));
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

    private void notifyRemoval(K key, Removal reason) {
        if (removalListener != null) removalListener.accept(key, reason);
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
