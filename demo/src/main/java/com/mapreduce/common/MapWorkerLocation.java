package com.mapreduce.common;

import java.util.List;
import java.util.Objects;

/**
 * Describes where a Reduce worker can fetch intermediate data from a single
 * Map worker.
 *
 * <p>The Coordinator hands out a list of these in response to a
 * {@code GET_MAP_LOCATIONS} request. Each entry identifies:
 * <ul>
 *   <li>which worker ran map tasks ({@code workerId})</li>
 *   <li>the host/port of that worker's <em>shuffle server</em> – a second TCP
 *       listener (separate from the control-plane connection) dedicated to
 *       serving intermediate spill files to reduce workers</li>
 *   <li>which {@link MapTask} IDs it completed, since each task has its own
 *       set of {@code part-<bucket>.txt} spill files on local disk</li>
 * </ul>
 */
public final class MapWorkerLocation {

    private final WorkerId      workerId;
    private final String        host;
    private final int           shufflePort;
    private final List<String>  completedTaskIds;
    private final String        intermediateDir;

    public MapWorkerLocation(WorkerId workerId,
                             String host,
                             int shufflePort,
                             List<String> completedTaskIds,
                             String intermediateDir) {
        this.workerId         = Objects.requireNonNull(workerId);
        this.host             = Objects.requireNonNull(host);
        this.shufflePort      = shufflePort;
        this.completedTaskIds = List.copyOf(completedTaskIds);
        this.intermediateDir  = Objects.requireNonNull(intermediateDir);
    }

    // ── Accessors ─────────────────────────────────────────────

    public WorkerId     getWorkerId()         { return workerId; }
    public String       getHost()             { return host; }
    public int          getShufflePort()      { return shufflePort; }
    public List<String> getCompletedTaskIds() { return completedTaskIds; }
    public String       getIntermediateDir()  { return intermediateDir; }

    // ── Wire encoding ─────────────────────────────────────────
    // Compact pipe-delimited string so many locations can be packed into
    // one Packet payload value: "workerId#host#port#dir#task1,task2,..."

    public String encode() {
        return String.join("#",
                workerId.toString(),
                host,
                String.valueOf(shufflePort),
                intermediateDir,
                String.join(",", completedTaskIds));
    }

    public static MapWorkerLocation decode(String s) {
        String[] parts = s.split("#", 5);
        WorkerId id  = WorkerId.of(parts[0]);
        String   h   = parts[1];
        int      p   = Integer.parseInt(parts[2]);
        String   dir = parts[3];
        List<String> tasks = (parts.length > 4 && !parts[4].isEmpty())
                ? List.of(parts[4].split(","))
                : List.of();
        return new MapWorkerLocation(id, h, p, tasks, dir);
    }

    /** Encodes a list of locations into one newline-joined wire string. */
    public static String encodeAll(List<MapWorkerLocation> locations) {
        StringBuilder sb = new StringBuilder();
        for (MapWorkerLocation loc : locations) {
            if (sb.length() > 0) sb.append('\n');
            sb.append(loc.encode());
        }
        return sb.toString();
    }

    /** Decodes a newline-joined wire string back into a list of locations. */
    public static List<MapWorkerLocation> decodeAll(String s) {
        if (s == null || s.isBlank()) return List.of();
        return java.util.Arrays.stream(s.split("\n"))
                .filter(line -> !line.isBlank())
                .map(MapWorkerLocation::decode)
                .toList();
    }

    @Override
    public String toString() {
        return String.format("MapWorkerLocation{worker=%s, %s:%d, tasks=%s}",
                workerId, host, shufflePort, completedTaskIds);
    }
}
