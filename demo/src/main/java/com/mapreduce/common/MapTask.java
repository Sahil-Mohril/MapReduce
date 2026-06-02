package com.mapreduce.common;

import java.util.Map;

public class MapTask {
    private final String taskId;
    private final String inputFilePath;
    private final long startByte;
    private final long endByte;
    private final String mapperClassName;
    private final int numReduceTasks;
    private final String intermediateDir;

    public MapTask(String taskId, String inputFilePath, long startByte, long endByte,
            String mapperClassName, int numReduceTasks, String intermediateDir) {
        this.endByte = endByte;
        this.taskId = taskId;
        this.inputFilePath = inputFilePath;
        this.startByte = startByte;
        this.mapperClassName = mapperClassName;
        this.numReduceTasks = numReduceTasks;
        this.intermediateDir = intermediateDir;
    }

    public String getTaskId() {
        return taskId;
    }

    public String getInputFilePath() {
        return inputFilePath;
    }

    public long getStartByte() {
        return startByte;
    }

    public long getEndByte() {
        return endByte;
    }

    public String getMapperClassName() {
        return mapperClassName;
    }

    public int getNumReduceTasks() {
        return numReduceTasks;
    }

    public String getIntermediateDir() {
        return intermediateDir;
    }

    public Map<String, String> toPayLoad() {
        return Map.of(
                "taskId", taskId,
                "inputFilePath", inputFilePath,
                "startByte", String.valueOf(startByte),
                "endByte", String.valueOf(endByte),
                "mapperClassName", mapperClassName,
                "numReduceTasks", String.valueOf(numReduceTasks),
                "intermediateDir", intermediateDir);
    }

    public MapTask fromPayload(Map<String, String> p) {
        return new MapTask(p.get("taskId"), p.get("inputFilePath"), Long.parseLong(p.get("startByte")),
                Long.parseLong(p.get("endByte")), p.get("mapperClassName"), Integer.parseInt(p.get("numReduceTasks")),
                p.get("intermediateDir"));
    }

    @Override
    public String toString() {
        return String.format(
                "MapTask{id=%s, file=%s, [%d,%d], mapper=%s, R=%d}",
                taskId, inputFilePath, startByte, endByte,
                mapperClassName, numReduceTasks);
    }
}
