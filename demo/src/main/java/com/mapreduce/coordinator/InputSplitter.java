package com.mapreduce.coordinator;

import com.mapreduce.common.MapTask;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.logging.Logger;

/**
 * Splits a large input file into {@link MapTask} descriptors.
 *
 * <h3>Algorithm</h3>
 * <ol>
 *   <li>Compute nominal split boundaries at every {@code splitSizeBytes} interval.</li>
 *   <li>For each boundary that lands mid-line, advance the cursor forward until
 *       the next {@code '\n'} character so that no line is ever split across two
 *       tasks.  This is the <em>line-boundary alignment</em> step.</li>
 *   <li>The adjusted position becomes the {@code startByte} of the next split.</li>
 * </ol>
 *
 * <h3>Worker contract</h3>
 * The worker reads from {@code startByte} and stops after it has consumed
 * {@code endByte} <em>and</em> finished the current line (i.e. it reads up to
 * and including the next {@code '\n'} beyond {@code endByte}).  This mirrors
 * what HDFS-based MapReduce does with InputSplits.
 */
public final class InputSplitter {

    private static final Logger log = Logger.getLogger(InputSplitter.class.getName());

    /** Default split size: 64 MiB – matches HDFS default block size. */
    public static final long DEFAULT_SPLIT_BYTES = 64L * 1024 * 1024;

    private final long   splitSizeBytes;
    private final String mapperClassName;
    private final int    numReduceTasks;
    private final String intermediateDir;

    public InputSplitter(long   splitSizeBytes,
                         String mapperClassName,
                         int    numReduceTasks,
                         String intermediateDir) {
        this.splitSizeBytes  = splitSizeBytes;
        this.mapperClassName = mapperClassName;
        this.numReduceTasks  = numReduceTasks;
        this.intermediateDir = intermediateDir;
    }

    /** Convenience constructor using the default 64 MiB split size. */
    public InputSplitter(String mapperClassName, int numReduceTasks, String intermediateDir) {
        this(DEFAULT_SPLIT_BYTES, mapperClassName, numReduceTasks, intermediateDir);
    }

    // ── Public API ────────────────────────────────────────────

    /**
     * Splits {@code filePath} and returns a list of {@link MapTask} objects,
     * one per split.
     *
     * @param filePath absolute path to the input file
     * @return ordered list of tasks (first task covers byte 0)
     * @throws IOException if the file cannot be read
     */
    public List<MapTask> split(String filePath) throws IOException {
        List<MapTask> tasks = new ArrayList<>();

        try (RandomAccessFile raf = new RandomAccessFile(filePath, "r")) {
            long fileSize = raf.length();

            if (fileSize == 0) {
                log.warning("Input file is empty: " + filePath);
                return tasks;
            }

            long start = 0;
            int  splitIndex = 0;

            while (start < fileSize) {
                // Nominal end of this split (may land mid-line)
                long nominalEnd = Math.min(start + splitSizeBytes - 1, fileSize - 1);

                // Adjust end forward to the next newline boundary
                long alignedEnd = alignToLineBoundary(raf, nominalEnd, fileSize);

                String taskId = String.format("map-%04d-%s", splitIndex,
                        UUID.randomUUID().toString().substring(0, 8));

                MapTask task = new MapTask(
                        taskId,
                        filePath,
                        start,
                        alignedEnd,
                        mapperClassName,
                        numReduceTasks,
                        intermediateDir);

                tasks.add(task);
                log.info(String.format("Split %d: bytes [%d, %d]  (~%.1f MB)",
                        splitIndex, start, alignedEnd,
                        (alignedEnd - start + 1) / (1024.0 * 1024.0)));

                start = alignedEnd + 1;
                splitIndex++;
            }
        }

        log.info(String.format("Created %d splits for file: %s", tasks.size(), filePath));
        return tasks;
    }

    // ── Line-boundary alignment ───────────────────────────────

    /**
     * Starting from {@code nominalEnd}, scans forward byte-by-byte until a
     * {@code '\n'} is found and returns that position.
     *
     * <p>If {@code nominalEnd} is already the last byte of the file, returns
     * {@code fileSize - 1} without scanning further (the last record in the
     * file may not have a trailing newline).
     *
     * @param raf        open random-access file
     * @param nominalEnd the unadjusted split boundary
     * @param fileSize   total file length in bytes
     * @return the position of the {@code '\n'} at or after {@code nominalEnd},
     *         or {@code fileSize - 1} if the file ends first
     */
    private long alignToLineBoundary(RandomAccessFile raf,
                                     long nominalEnd,
                                     long fileSize) throws IOException {
        // Already at the very end – no alignment needed
        if (nominalEnd >= fileSize - 1) {
            return fileSize - 1;
        }

        raf.seek(nominalEnd);
        int b = raf.read();  // read the byte at nominalEnd itself

        // Lucky case: split boundary falls exactly on a newline
        if (b == '\n') return nominalEnd;

        // Scan forward until we hit '\n' or EOF
        long pos = nominalEnd + 1;
        while (pos < fileSize) {
            b = raf.read();
            if (b == '\n' || b == -1) return pos;
            pos++;
        }

        // No newline found before EOF – return last byte
        return fileSize - 1;
    }

    // ── Accessors ─────────────────────────────────────────────

    public long getSplitSizeBytes()  { return splitSizeBytes; }
    public int  getNumReduceTasks()  { return numReduceTasks; }
}
