package com.mapreduce.worker;

import com.mapreduce.api.Context;
import com.mapreduce.common.ReduceTask;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.logging.Logger;

/**
 * {@link Context} implementation used by a {@link com.mapreduce.api.Reducer}
 * to write its final aggregated output.
 *
 * <h3>Output file naming</h3>
 * Mirrors classic Hadoop MapReduce convention:
 * <pre>
 *   &lt;outputDir&gt; / part-r-&lt;bucketId, zero-padded to 5 digits&gt;
 * </pre>
 * e.g. {@code part-r-00000}, {@code part-r-00001}, ... one file per reduce
 * bucket, so the final result set is simply the union of every
 * {@code part-r-*} file in the output directory — no merging required.
 *
 * <h3>Record format</h3>
 * Tab-separated {@code key\tvalue} per line, matching the intermediate
 * spill-file format used earlier in the pipeline, for consistency.
 */
public final class ReducerOutputWriter implements Context<Object, Object>, Closeable {

    private static final Logger log = Logger.getLogger(ReducerOutputWriter.class.getName());

    private final BufferedWriter writer;
    private final Path           outputPath;
    private long                 recordsWritten = 0;
    private long                 bytesWritten   = 0;

    public ReducerOutputWriter(ReduceTask task) throws IOException {
        Path outDir = Paths.get(task.getOutputDir());
        Files.createDirectories(outDir);

        String fileName = String.format("part-r-%05d", task.getBucketId());
        this.outputPath = outDir.resolve(fileName);

        this.writer = Files.newBufferedWriter(outputPath,
                StandardCharsets.UTF_8,
                StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING);

        log.info(String.format("[%s] ReducerOutputWriter created: %s",
                task.getTaskId(), outputPath));
    }

    @Override
    public void emit(Object key, Object value) {
        try {
            String k = String.valueOf(key);
            String v = String.valueOf(value);
            writer.write(k);
            writer.write('\t');
            writer.write(v);
            writer.newLine();
            recordsWritten++;
            // +1 for the tab, +1 for the newline (close enough for a benchmark metric)
            bytesWritten += k.length() + v.length() + 2;
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to write reducer output", e);
        }
    }

    @Override
    public void close() throws IOException {
        writer.close();
        log.info(String.format("ReducerOutputWriter closed: %s (%d records, %d bytes)",
                outputPath, recordsWritten, bytesWritten));
    }

    public Path getOutputPath()    { return outputPath; }
    public long getRecordsWritten() { return recordsWritten; }
    public long getBytesWritten()   { return bytesWritten; }
}
