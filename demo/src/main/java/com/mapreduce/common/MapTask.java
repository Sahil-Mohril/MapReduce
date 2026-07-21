package com.mapreduce.common;

import java.util.Objects;

/**
 * Descriptor for one Map task.
 *
 * <p>The Coordinator creates one {@code MapTask} per file split and sends it to
 * an idle worker via the wire protocol.  The worker re-constructs the task from
 * the packet payload and begins reading its assigned byte range.
 *
 * <h3>Split boundary contract</h3>
 * <ul>
 *   <li>{@code startByte} – first byte the worker should read (inclusive).</li>
 *   <li>{@code endByte}   – last byte of the nominal split (inclusive).  The worker
 *       reads <em>past</em> this position until the next {@code '\n'} so that no
 *       line is ever chopped at a split boundary.</li>
 * </ul>
 */
public final class MapTask {

    private final String taskId;
    private final String inputFilePath;
    private final long   startByte;
    private final long   endByte;           // nominal end – worker reads to next '\n'
    private final String mapperClassName;   // fully-qualified user Mapper class
    private final int    numReduceTasks;    // R – used for partitioning
    private final String intermediateDir;  // local dir where spill files are written

    public MapTask(String taskId,
                   String inputFilePath,
                   long   startByte,
                   long   endByte,
                   String mapperClassName,
                   int    numReduceTasks,
                   String intermediateDir) {
        this.taskId          = Objects.requireNonNull(taskId);
        this.inputFilePath   = Objects.requireNonNull(inputFilePath);
        this.startByte       = startByte;
        this.endByte         = endByte;
        this.mapperClassName = Objects.requireNonNull(mapperClassName);
        this.numReduceTasks  = numReduceTasks;
        this.intermediateDir = Objects.requireNonNull(intermediateDir);
    }

    // ── Accessors ─────────────────────────────────────────────

    public String getTaskId()          { return taskId; }
    public String getInputFilePath()   { return inputFilePath; }
    public long   getStartByte()       { return startByte; }
    public long   getEndByte()         { return endByte; }
    public String getMapperClassName() { return mapperClassName; }
    public int    getNumReduceTasks()  { return numReduceTasks; }
    public String getIntermediateDir() { return intermediateDir; }

    // ── Wire serialisation  ───────────────────────────────────
    // We reuse the Packet map-of-strings approach from Phase 1.

    public java.util.Map<String, String> toPayload() {
        return java.util.Map.of(
            "taskId",          taskId,
            "inputFilePath",   inputFilePath,
            "startByte",       String.valueOf(startByte),
            "endByte",         String.valueOf(endByte),
            "mapperClassName", mapperClassName,
            "numReduceTasks",  String.valueOf(numReduceTasks),
            "intermediateDir", intermediateDir
        );
    }

    public static MapTask fromPayload(java.util.Map<String, String> p) {
        return new MapTask(
            p.get("taskId"),
            p.get("inputFilePath"),
            Long.parseLong(p.get("startByte")),
            Long.parseLong(p.get("endByte")),
            p.get("mapperClassName"),
            Integer.parseInt(p.get("numReduceTasks")),
            p.get("intermediateDir")
        );
    }

    @Override
    public String toString() {
        return String.format(
            "MapTask{id=%s, file=%s, [%d,%d], mapper=%s, R=%d}",
            taskId, inputFilePath, startByte, endByte,
            mapperClassName, numReduceTasks);
    }
}
