package com.mapreduce.common;

import java.util.Map;
import java.util.Objects;

/**
 * Descriptor for one Reduce task.
 *
 * <p>Unlike a {@link MapTask} (which points at a byte range of an input file),
 * a {@code ReduceTask} simply identifies a bucket ID. The reduce worker that
 * receives this task is responsible for:
 * <ol>
 *   <li>Asking the Coordinator which map workers hold data ({@code GET_MAP_LOCATIONS})</li>
 *   <li>Fetching every {@code part-<bucketId>.txt} file from those workers</li>
 *   <li>Sorting and grouping the merged records by key</li>
 *   <li>Feeding each key's value list into the user's {@code Reducer}
 *       (identified by {@link #reducerClassName}), writing results to
 *       {@code part-r-<bucketId>} in {@link #outputDir}</li>
 * </ol>
 */
public final class ReduceTask {

    private final String taskId;
    private final int    bucketId;          // 0..R-1
    private final int    numReducers;       // R, for validation
    private final String outputDir;         // where the final reduce output goes
    private final String reducerClassName;  // fully-qualified user Reducer class

    public ReduceTask(String taskId, int bucketId, int numReducers,
                      String outputDir, String reducerClassName) {
        this.taskId           = Objects.requireNonNull(taskId);
        this.bucketId         = bucketId;
        this.numReducers      = numReducers;
        this.outputDir        = Objects.requireNonNull(outputDir);
        this.reducerClassName = Objects.requireNonNull(reducerClassName);
    }

    public String getTaskId()           { return taskId; }
    public int    getBucketId()         { return bucketId; }
    public int    getNumReducers()      { return numReducers; }
    public String getOutputDir()        { return outputDir; }
    public String getReducerClassName() { return reducerClassName; }

    // ── Wire serialisation ────────────────────────────────────

    public Map<String, String> toPayload() {
        return Map.of(
            "taskId",           taskId,
            "bucketId",         String.valueOf(bucketId),
            "numReducers",      String.valueOf(numReducers),
            "outputDir",        outputDir,
            "reducerClassName", reducerClassName
        );
    }

    public static ReduceTask fromPayload(Map<String, String> p) {
        return new ReduceTask(
            p.get("taskId"),
            Integer.parseInt(p.get("bucketId")),
            Integer.parseInt(p.get("numReducers")),
            p.get("outputDir"),
            p.get("reducerClassName")
        );
    }

    @Override
    public String toString() {
        return String.format("ReduceTask{id=%s, bucket=%d/%d, reducer=%s}",
                taskId, bucketId, numReducers, reducerClassName);
    }
}
