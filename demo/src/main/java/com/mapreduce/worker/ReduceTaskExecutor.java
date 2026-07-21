package com.mapreduce.worker;

import com.mapreduce.api.Reducer;
import com.mapreduce.common.MapWorkerLocation;
import com.mapreduce.common.ReduceTask;
import com.mapreduce.worker.ShuffleClient.IntermediateRecord;

import java.util.List;
import java.util.Map;
import java.util.logging.Logger;

/**
 * Executes a single {@link ReduceTask} end-to-end:
 * <ol>
 *   <li>Shuffle: fetch this bucket's intermediate records from every map worker
 *       ({@link ShuffleClient}).</li>
 *   <li>Sort &amp; group: collapse into a key-ordered {@code Map<String,List<String>>}
 *       via {@link SortedShuffleResult} (backed by {@link java.util.TreeMap}).</li>
 *   <li>Reduce: for each unique key, in sorted order, bundle all its values into
 *       a {@code List} and feed them into the user's {@link Reducer}, loaded
 *       dynamically via reflection — mirroring how {@code MapTaskExecutor}
 *       loads the user's {@code Mapper}.</li>
 *   <li>Write: every {@code context.emit()} call from the Reducer is persisted
 *       to {@code part-r-&lt;bucketId&gt;} via {@link ReducerOutputWriter}.</li>
 * </ol>
 */
@SuppressWarnings("unchecked")
public final class ReduceTaskExecutor {

    private static final Logger log = Logger.getLogger(ReduceTaskExecutor.class.getName());

    private final ReduceTask task;

    public ReduceTaskExecutor(ReduceTask task) {
        this.task = task;
    }

    /** Result of one reduce task execution, used for the final benchmark report. */
    public record ReduceResult(long uniqueKeys,
                               long inputRecords,
                               long outputRecords,
                               long networkBytesIn,
                               long outputBytesWritten,
                               java.nio.file.Path outputFile) {}

    /**
     * Runs the full shuffle → sort → reduce → write pipeline for this bucket.
     *
     * @param locations the map workers to fetch intermediate data from
     * @return summary metrics for the Coordinator's benchmark report
     */
    public ReduceResult execute(List<MapWorkerLocation> locations) throws Exception {
        log.info("Executing " + task);

        // ── Step 1: Shuffle ────────────────────────────────────
        ShuffleClient client = new ShuffleClient(task.getBucketId());
        List<IntermediateRecord> records = client.fetchAll(locations);

        long networkBytesIn = estimateBytes(records);
        log.info(String.format("[%s] Shuffle complete: %d records (~%d bytes) from %d worker(s)",
                task.getTaskId(), records.size(), networkBytesIn, locations.size()));

        // ── Step 2: Sort & group ───────────────────────────────
        SortedShuffleResult sorted = new SortedShuffleResult().sortAndGroup(records);
        Map<String, List<String>> grouped = sorted.getGroupedSorted();
        log.info(String.format("[%s] Sorted & grouped: %d unique keys",
                task.getTaskId(), grouped.size()));

        // ── Step 3 + 4: Reduce & write ──────────────────────────
        Reducer<String, String, Object, Object> reducer = loadReducer(task.getReducerClassName());

        try (ReducerOutputWriter writer = new ReducerOutputWriter(task)) {
            for (Map.Entry<String, List<String>> entry : grouped.entrySet()) {
                String       key    = entry.getKey();
                List<String> values = entry.getValue();   // "bundles all corresponding values into an iterator"
                reducer.reduce(key, values, writer);
            }

            ReduceResult result = new ReduceResult(
                    grouped.size(),
                    sorted.getTotalRecords(),
                    writer.getRecordsWritten(),
                    networkBytesIn,
                    writer.getBytesWritten(),
                    writer.getOutputPath());

            log.info(String.format(
                    "[%s] Reduce complete: %d input records -> %d output records, written to %s",
                    task.getTaskId(), result.inputRecords(), result.outputRecords(), result.outputFile()));

            return result;
        }
    }

    // ── Reflection loader (mirrors MapTaskExecutor.loadMapper) ─

    private Reducer<String, String, Object, Object> loadReducer(String className)
            throws ReflectiveOperationException {
        log.info("Loading reducer class: " + className);
        return (Reducer<String, String, Object, Object>)
                Class.forName(className)
                     .getDeclaredConstructor()
                     .newInstance();
    }

    /** Rough byte-size estimate of fetched records, for the network-bytes benchmark metric. */
    private long estimateBytes(List<IntermediateRecord> records) {
        long total = 0;
        for (IntermediateRecord r : records) {
            total += r.key().length() + r.value().length() + 2;   // +tab +newline
        }
        return total;
    }
}
