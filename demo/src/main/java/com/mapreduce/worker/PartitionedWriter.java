package com.mapreduce.worker;

import com.mapreduce.api.Context;
import com.mapreduce.common.MapTask;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.logging.Logger;

/**
 * {@link Context} implementation that partitions mapper output into {@code R}
 * local spill files using the formula:
 * <pre>
 *   bucket = Math.abs(key.hashCode()) % R
 * </pre>
 *
 * <h3>Spill file naming</h3>
 * <pre>
 *   &lt;intermediateDir&gt; / &lt;taskId&gt; / part-&lt;bucket&gt;.txt
 * </pre>
 *
 * <h3>Record format</h3>
 * Each line in a spill file is a tab-separated key-value pair:
 * <pre>
 *   key\tvalue\n
 * </pre>
 * The Reducer (Phase 3) will read these files directly.
 *
 * <p>Writers are buffered (8 KiB per bucket) and flushed on {@link #close()}.
 */
public final class PartitionedWriter<K, V> implements Context<K, V>, Closeable {

    private static final Logger log = Logger.getLogger(PartitionedWriter.class.getName());

    private final int              numBuckets;
    private final BufferedWriter[] buckets;       // index = bucket number
    private final List<Path>       spillPaths;
    private final String           taskId;

    private long recordsWritten = 0;

    public PartitionedWriter(MapTask task) throws IOException {
        this.numBuckets = task.getNumReduceTasks();
        this.taskId     = task.getTaskId();
        this.buckets    = new BufferedWriter[numBuckets];
        this.spillPaths = new ArrayList<>(numBuckets);

        // Create per-task intermediate directory
        Path taskDir = Paths.get(task.getIntermediateDir(), task.getTaskId());
        Files.createDirectories(taskDir);

        for (int i = 0; i < numBuckets; i++) {
            Path spillFile = taskDir.resolve("part-" + i + ".txt");
            spillPaths.add(spillFile);
            buckets[i] = Files.newBufferedWriter(spillFile,
                    StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.TRUNCATE_EXISTING);
        }

        log.info(String.format("[%s] PartitionedWriter created: %d buckets in %s",
                taskId, numBuckets, taskDir));
    }

    // ── Context#emit ──────────────────────────────────────────

    /**
     * Partitions {@code key} to a bucket and appends the record to that
     * bucket's spill file.
     *
     * <p>The hashing formula is:
     * <pre>
     *   bucket = Math.abs(key.hashCode()) % R
     * </pre>
     * Using {@code Math.abs} avoids negative remainders for negative hash codes.
     * Note: {@code Integer.MIN_VALUE} is handled by taking the absolute value
     * of the modulo result rather than the hash code, to avoid overflow.
     */
    @Override
    public void emit(K key, V value) {
        if (key == null) throw new NullPointerException("Mapper emitted null key");

        int bucket = Math.abs(key.hashCode() % numBuckets);

        try {
            buckets[bucket].write(key.toString());
            buckets[bucket].write('\t');
            buckets[bucket].write(value == null ? "" : value.toString());
            buckets[bucket].newLine();
            recordsWritten++;
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to write to bucket " + bucket, e);
        }
    }

    // ── Lifecycle ─────────────────────────────────────────────

    /**
     * Flushes and closes all bucket writers.
     * Must be called after the mapper finishes its split.
     */
    @Override
    public void close() throws IOException {
        IOException first = null;
        for (int i = 0; i < numBuckets; i++) {
            try {
                if (buckets[i] != null) buckets[i].close();
            } catch (IOException e) {
                if (first == null) first = e;
            }
        }
        log.info(String.format("[%s] PartitionedWriter closed. Records written: %d",
                taskId, recordsWritten));
        if (first != null) throw first;
    }

    // ── Accessors ─────────────────────────────────────────────

    public long       getRecordsWritten() { return recordsWritten; }
    public List<Path> getSpillPaths()     { return List.copyOf(spillPaths); }
}
