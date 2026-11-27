package com.cancache.agent.core;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;

/** One deadline per key, with amortized O(log n) updates/removals and O(1) access to the next expiry.
 * All access is protected by the owning cache segment's lock.
 */
final class ExpirationIndex<K> {
    private ArrayList<Entry<K>> heap = new ArrayList<>();
    private Map<K, Entry<K>> entries = new HashMap<>();
    private int peakSize;

    void update(K key, long deadline) {
        if (deadline <= 0L) {
            remove(key);
            return;
        }
        Entry<K> entry = entries.get(key);
        if (entry == null) {
            entry = new Entry<>(key, deadline, heap.size());
            entries.put(key, entry);
            heap.add(entry);
            peakSize = Math.max(peakSize, heap.size());
            siftUp(entry.index);
        } else {
            long previous = entry.deadline;
            entry.deadline = deadline;
            if (deadline < previous) siftUp(entry.index);
            else if (deadline > previous) siftDown(entry.index);
        }
    }

    void remove(K key) {
        Entry<K> removed = entries.remove(key);
        if (removed == null) return;
        int index = removed.index;
        Entry<K> last = heap.removeLast();
        if (index == heap.size()) {
            trimIfSparse();
            return;
        }
        heap.set(index, last);
        last.index = index;
        if (index > 0 && last.deadline < heap.get((index - 1) / 2).deadline) {
            siftUp(index);
        } else {
            siftDown(index);
        }
        trimIfSparse();
    }

    K pollExpired(long now) {
        if (heap.isEmpty() || heap.getFirst().deadline > now) return null;
        K key = heap.getFirst().key;
        remove(key);
        return key;
    }

    int size() {
        return heap.size();
    }

    void clear() {
        heap = new ArrayList<>();
        entries = new HashMap<>();
        peakSize = 0;
    }

    private void trimIfSparse() {
        // Neither container shrinks its backing storage on removal. Rebuild only
        // after enough deletions to amortize the copy, retaining constant slack
        // for small indexes and no historical peak allocation for large ones.
        if (peakSize >= 256 && heap.size() <= peakSize / 4) {
            heap = new ArrayList<>(heap);
            entries = new HashMap<>(entries);
            peakSize = heap.size();
        }
    }

    private void siftUp(int index) {
        Entry<K> entry = heap.get(index);
        while (index > 0) {
            int parentIndex = (index - 1) / 2;
            Entry<K> parent = heap.get(parentIndex);
            if (entry.deadline >= parent.deadline) break;
            heap.set(index, parent);
            parent.index = index;
            index = parentIndex;
        }
        heap.set(index, entry);
        entry.index = index;
    }

    private void siftDown(int index) {
        Entry<K> entry = heap.get(index);
        int firstLeaf = heap.size() / 2;
        while (index < firstLeaf) {
            int childIndex = index * 2 + 1;
            Entry<K> child = heap.get(childIndex);
            if (childIndex + 1 < heap.size() && heap.get(childIndex + 1).deadline < child.deadline) {
                child = heap.get(++childIndex);
            }
            if (entry.deadline <= child.deadline) break;
            heap.set(index, child);
            child.index = index;
            index = childIndex;
        }
        heap.set(index, entry);
        entry.index = index;
    }

    private static final class Entry<K> {
        final K key;
        long deadline;
        int index;

        Entry(K key, long deadline, int index) {
            this.key = key;
            this.deadline = deadline;
            this.index = index;
        }
    }
}
