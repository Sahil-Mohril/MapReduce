package com.mapreduce.coordinator;

import com.mapreduce.common.WorkerId;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Accumulates job-wide metrics as map and reduce tasks complete, for the
 * final benchmark report printed once every reduce worker reports success.
 *
 * <h3>Tracked metrics</h3>
 * <ul>
 *   <li>Total job wall-clock time (job start → last reduce task complete)</li>
 *   <li>Total network bytes transferred during shuffle (sum across all
 *       reduce tasks' {@code networkBytesIn})</li>
 *   <li>Tasks completed per worker — both map and reduce — keyed by
 *       {@link WorkerId}, so the report shows cluster load balance</li>
 * </ul>
 */
public final class BenchmarkReport {

    private final long jobStartNanos = System.nanoTime();
    private volatile long jobEndNanos = -1;

    private final AtomicLong totalNetworkBytes   = new AtomicLong(0);
    private final AtomicLong totalMapRecords     = new AtomicLong(0);
    private final AtomicLong totalReduceRecords  = new AtomicLong(0);
    private final AtomicLong totalUniqueKeys     = new AtomicLong(0);

    /** workerId -> number of map tasks completed by that worker. */
    private final ConcurrentHashMap<WorkerId, AtomicLong> mapTasksPerWorker = new ConcurrentHashMap<>();

    /** workerId -> number of reduce tasks completed by that worker. */
    private final ConcurrentHashMap<WorkerId, AtomicLong> reduceTasksPerWorker = new ConcurrentHashMap<>();

    // ── Recording ─────────────────────────────────────────────

    public void recordMapTaskComplete(WorkerId worker) {
        mapTasksPerWorker.computeIfAbsent(worker, w -> new AtomicLong(0)).incrementAndGet();
    }

    public void recordReduceTaskComplete(WorkerId worker, long networkBytes,
                                         long inputRecords, long outputRecords,
                                         long uniqueKeys) {
        reduceTasksPerWorker.computeIfAbsent(worker, w -> new AtomicLong(0)).incrementAndGet();
        totalNetworkBytes.addAndGet(networkBytes);
        totalMapRecords.addAndGet(inputRecords);
        totalReduceRecords.addAndGet(outputRecords);
        totalUniqueKeys.addAndGet(uniqueKeys);
    }

    /** Call once when the last reduce task completes, to freeze the wall-clock total. */
    public void markJobComplete() {
        if (jobEndNanos < 0) {
            jobEndNanos = System.nanoTime();
        }
    }

    // ── Report generation ─────────────────────────────────────

    /**
     * Renders the full benchmark report as a human-readable string, formatted
     * for printing to stdout/log when the job finishes.
     */
    public String render() {
        markJobComplete();   // safety net if caller forgot

        long elapsedMs = (jobEndNanos - jobStartNanos) / 1_000_000;
        StringBuilder sb = new StringBuilder();

        sb.append("\n");
        sb.append("================================================================\n");
        sb.append("                  MAPREDUCE JOB BENCHMARK REPORT                \n");
        sb.append("================================================================\n");
        sb.append(String.format("  Total processing time     : %,d ms (%.2f s)%n",
                elapsedMs, elapsedMs / 1000.0));
        sb.append(String.format("  Network bytes transferred : %,d bytes (%.2f MB)%n",
                totalNetworkBytes.get(), totalNetworkBytes.get() / (1024.0 * 1024.0)));
        sb.append(String.format("  Total intermediate records: %,d%n", totalMapRecords.get()));
        sb.append(String.format("  Total unique keys reduced : %,d%n", totalUniqueKeys.get()));
        sb.append(String.format("  Total final output records: %,d%n", totalReduceRecords.get()));
        sb.append("----------------------------------------------------------------\n");
        sb.append("  Tasks completed per worker:\n");

        // Union of all workers that did either map or reduce work
        var allWorkers = new java.util.TreeSet<String>();
        mapTasksPerWorker.keySet().forEach(w -> allWorkers.add(w.toString()));
        reduceTasksPerWorker.keySet().forEach(w -> allWorkers.add(w.toString()));

        if (allWorkers.isEmpty()) {
            sb.append("    (no workers recorded)\n");
        } else {
            sb.append(String.format("    %-38s  %8s  %8s%n", "Worker ID", "Map", "Reduce"));
            for (String w : allWorkers) {
                long mapCount = mapTasksPerWorker.getOrDefault(
                        WorkerId.of(w), new AtomicLong(0)).get();
                long redCount = reduceTasksPerWorker.getOrDefault(
                        WorkerId.of(w), new AtomicLong(0)).get();
                sb.append(String.format("    %-38s  %8d  %8d%n", w, mapCount, redCount));
            }
        }

        sb.append("================================================================\n");
        return sb.toString();
    }

    // ── Accessors (for tests) ────────────────────────────────

    public long getTotalNetworkBytes()  { return totalNetworkBytes.get(); }
    public long getTotalMapRecords()    { return totalMapRecords.get(); }
    public long getTotalReduceRecords() { return totalReduceRecords.get(); }
    public long getElapsedMs() {
        long end = jobEndNanos < 0 ? System.nanoTime() : jobEndNanos;
        return (end - jobStartNanos) / 1_000_000;
    }
    public Map<WorkerId, Long> getMapTasksPerWorker() {
        Map<WorkerId, Long> out = new java.util.HashMap<>();
        mapTasksPerWorker.forEach((k, v) -> out.put(k, v.get()));
        return out;
    }
    public Map<WorkerId, Long> getReduceTasksPerWorker() {
        Map<WorkerId, Long> out = new java.util.HashMap<>();
        reduceTasksPerWorker.forEach((k, v) -> out.put(k, v.get()));
        return out;
    }
}
