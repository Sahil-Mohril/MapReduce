package com.mapreduce.worker;

import com.mapreduce.worker.ShuffleClient.IntermediateRecord;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.logging.Logger;

/**
 * Sorts and groups intermediate records pulled across the network during the
 * shuffle phase.
 *
 * <p>Uses a {@link TreeMap} keyed by the intermediate key string. A
 * {@code TreeMap} keeps entries in natural (lexicographic) key order at all
 * times via its red-black tree implementation, which gives us two things for
 * free:
 * <ul>
 *   <li><b>Sorting</b> – iterating the map yields keys in ascending order,
 *       exactly what a Reducer expects.</li>
 *   <li><b>Grouping</b> – every value for a given key naturally accumulates
 *       under that key's single entry, so identical keys are never
 *       duplicated as separate entries.</li>
 * </ul>
 *
 * <p>This trades a bit of insert-time cost (O(log n) per insert instead of
 * O(1) for a hash map) for guaranteed sorted iteration with no separate sort
 * pass — appropriate for this engine's in-memory shuffle, where the working
 * set for one bucket is expected to fit in a worker's heap.
 */
public final class SortedShuffleResult {

    private static final Logger log = Logger.getLogger(SortedShuffleResult.class.getName());

    /**
     * key → all values emitted for that key, in the order they were received
     * across the network (insertion order within a bucket is not guaranteed
     * to be globally meaningful, but is preserved per-key for reproducibility).
     */
    private final TreeMap<String, List<String>> grouped = new TreeMap<>();

    private long totalRecords = 0;

    // ── Building ──────────────────────────────────────────────

    /**
     * Sorts and groups a flat list of records pulled from the network.
     *
     * @param records unsorted records from {@link ShuffleClient#fetchAll}
     * @return this instance, for chaining
     */
    public SortedShuffleResult sortAndGroup(List<IntermediateRecord> records) {
        long start = System.nanoTime();

        for (IntermediateRecord r : records) {
            grouped.computeIfAbsent(r.key(), k -> new ArrayList<>()).add(r.value());
            totalRecords++;
        }

        long elapsedMs = (System.nanoTime() - start) / 1_000_000;
        log.info(String.format(
                "Sorted & grouped %d records into %d unique keys in %d ms",
                totalRecords, grouped.size(), elapsedMs));

        return this;
    }

    // ── Access ────────────────────────────────────────────────

    /**
     * Returns the grouped, sorted view: an immutable map iterating in
     * ascending key order, where each value is the full list of values
     * emitted for that key (the "values iterator" a Reducer expects).
     */
    public Map<String, List<String>> getGroupedSorted() {
        return java.util.Collections.unmodifiableMap(grouped);
    }

    public long getTotalRecords()   { return totalRecords; }
    public int  getUniqueKeyCount() { return grouped.size(); }

    /** True if this bucket produced no data at all (every map task emitted nothing for it). */
    public boolean isEmpty() { return grouped.isEmpty(); }
}
