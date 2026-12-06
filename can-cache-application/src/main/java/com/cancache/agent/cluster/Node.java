package com.cancache.agent.cluster;

import java.time.Duration;
import java.util.Objects;

/**
 * Kümedeki her fiziksel veya mantıksal düğümün sunması gereken temel önbellek
 * operasyonlarını tarif eder. İstemci katmanı bu arayüzü kullanarak değer
 * yazma, okuma, silme ve düğüm kimliğini öğrenme işlemlerini soyutlar.
 */
public interface Node<K,V>
{
    boolean set(K key, V value, Duration ttl);
    V get(K key);
    boolean delete(K key);
    default boolean replayLegacyDelete(K key) {
        return delete(key);
    }
    boolean compareAndSwap(K key, V value, long expectedCas, Duration ttl);
    /** Apply a replication record only if it is not older than the stored version. */
    default boolean apply(K key, V value, Duration ttl) {
        synchronized (this) {
            V current = get(key);
            return ReplicaRecord.mayApply(current, value) && set(key, value, ttl);
        }
    }
    /** Exact-value CAS, including null, used for primary admission and legacy repair. */
    default boolean compareAndSet(K key, V expected, V value, Duration ttl) {
        synchronized (this) {
            return Objects.equals(get(key), expected) && set(key, value, ttl);
        }
    }
    void clear();
    default void installFlush(FlushState.Snapshot snapshot) {
        throw new UnsupportedOperationException("Node does not support replicated flush");
    }
    String id();
}
