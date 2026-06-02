package com.mapreduce.master;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.logging.Logger;

import com.mapreduce.common.MapTask;

public class InputSplitter {
    private static final Logger log = Logger.getLogger(InputSplitter.class.getName());
    public static final long defaultSplit = 64L * 1024 * 1024;
    private final long splitSizeBytes;
    private final String mapperClassName;
    private final String intermediateDir;
    private final int numReduceTask;

    public InputSplitter(long splitSizeBytes, String mapperClassName,
            int numReduceTask, String intermediateDir

    ) {
        this.splitSizeBytes = splitSizeBytes;
        this.mapperClassName = mapperClassName;
        this.intermediateDir = intermediateDir;
        this.numReduceTask = numReduceTask;
    }

    public InputSplitter(String mapperClassName, int numReduceTasks, String intermediateDir) {
        this(defaultSplit, mapperClassName, numReduceTasks, intermediateDir);
    }

    public List<MapTask> split(String filePath) throws IOException {
        List<MapTask> tasks = new ArrayList<>();
        try (RandomAccessFile raf = new RandomAccessFile(filePath, "r")) {
            long fileSize = raf.length();
            long start = 0;
            int split = 0;
            while (start < fileSize) {
                long end = Math.min(start + splitSizeBytes - 1, fileSize - 1);
                end = align(raf, end, fileSize);
                String taskId = String.format("map-%04d-%s", split,
                        UUID.randomUUID().toString().substring(0, 8));
                MapTask task = new MapTask(taskId, filePath, start, end, mapperClassName, numReduceTask,
                        intermediateDir);
                tasks.add(task);
                System.out.println(split + "start: " + start + "end: " + end);
                log.info(String.format("Split %d: bytes [%d, %d]  (~%.1f MB)",
                        split, start, end,
                        (end - start + 1) / (1024.0 * 1024.0)));
                start = end + 1;
                split++;
            }
            return tasks;

        }
    }

    public long align(RandomAccessFile raf, long end, long fileSize) throws IOException {
        if (end > fileSize - 1) {
            return fileSize - 1;
        }
        raf.seek(end);
        int b = raf.read();
        if (b == '\n')
            return end;
        long pos = end + 1;
        while (pos < fileSize) {
            b = raf.read();
            if (b == -1 || b == '\n')
                return pos;
            pos++;
        }
        return fileSize - 1;

    }

}
