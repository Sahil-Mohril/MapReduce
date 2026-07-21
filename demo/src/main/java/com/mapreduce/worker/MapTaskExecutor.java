package com.mapreduce.worker;

import com.mapreduce.api.Mapper;
import com.mapreduce.common.MapTask;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.util.logging.Logger;

/**
 * Executes a single {@link MapTask} on a Worker thread.
 *
 * <h3>Execution steps</h3>
 * <ol>
 *   <li>Dynamically load the user's {@link Mapper} class via reflection.</li>
 *   <li>Open the input file using {@link RandomAccessFile} + {@link FileChannel}
 *       for efficient, seekable I/O.</li>
 *   <li>Seek to {@code task.startByte()}.
 *       <ul>
 *         <li>If {@code startByte > 0}, skip forward past the first partial line
 *             (it belongs to the previous split's task).</li>
 *       </ul>
 *   </li>
 *   <li>Read line-by-line, calling {@link Mapper#map} for each line, until the
 *       cursor has passed {@code task.endByte()} <em>and</em> the current line
 *       is complete.</li>
 *   <li>Write partitioned output via {@link PartitionedWriter}.</li>
 * </ol>
 *
 * <h3>Line-boundary contract</h3>
 * The splitter guarantees that {@code endByte} is always the position of a
 * {@code '\n'} character (or the last byte of the file).  The executor:
 * <ul>
 *   <li>At the <em>start</em>: if {@code startByte > 0}, the cursor may land
 *       in the middle of a line that was already emitted by the preceding split.
 *       We skip to the next {@code '\n'} before processing.</li>
 *   <li>At the <em>end</em>: we stop after finishing the line that straddles
 *       {@code endByte}, so the last record is always complete.</li>
 * </ul>
 */
@SuppressWarnings("unchecked")
public final class MapTaskExecutor {

    private static final Logger log = Logger.getLogger(MapTaskExecutor.class.getName());

    /** Read buffer size: 256 KiB for efficient channel reads. */
    private static final int BUFFER_SIZE = 256 * 1024;

    private final MapTask task;

    public MapTaskExecutor(MapTask task) {
        this.task = task;
    }

    // ── Public execute ────────────────────────────────────────

    /**
     * Runs the map task end-to-end.
     *
     * @return the number of intermediate records emitted
     * @throws Exception on reflection, I/O, or user-code failure
     */
    public long execute() throws Exception {
        log.info("Executing " + task);

        // ── Step 1: Load user Mapper via reflection ───────────
        Mapper<Long, String, Object, Object> mapper = loadMapper(task.getMapperClassName());

        // ── Step 2: Open file ─────────────────────────────────
        try (RandomAccessFile raf   = new RandomAccessFile(task.getInputFilePath(), "r");
             FileChannel       chan  = raf.getChannel();
             PartitionedWriter<Object, Object> writer = new PartitionedWriter<>(task)) {

            long fileSize  = raf.length();
            long readStart = task.getStartByte();
            long readEnd   = Math.min(task.getEndByte(), fileSize - 1);

            // ── Step 3: Seek; skip partial first line ─────────
            chan.position(readStart);
            if (readStart > 0) {
                // Skip bytes that belong to the previous split
                skipToNextLine(chan);
            }

            // ── Step 4: Line-by-line read & map ──────────────
            LineReader reader = new LineReader(chan, BUFFER_SIZE, fileSize);
            long linesProcessed = 0;

            while (chan.position() <= readEnd + 1 || reader.hasBufferedData()) {
                long   lineOffset = chan.position() - reader.bufferedBytes();
                String line       = reader.readLine();
                if (line == null) break;   // EOF

                // Emit only non-empty lines
                if (!line.isEmpty()) {
                    mapper.map(lineOffset, line, writer);
                    linesProcessed++;
                }

                // Stop after we've consumed past endByte AND finished the line
                if (chan.position() - reader.bufferedBytes() > readEnd && line != null) {
                    break;
                }
            }

            long records = writer.getRecordsWritten();
            log.info(String.format("[%s] Map complete. Lines read: %d  Records emitted: %d  Spill files: %s",
                    task.getTaskId(), linesProcessed, records, writer.getSpillPaths()));
            return records;
        }
    }

    // ── Reflection loader ─────────────────────────────────────

    /**
     * Dynamically instantiates the user's Mapper class.
     *
     * <pre>
     *   Mapper&lt;?,?,?,?&gt; mapper = (Mapper&lt;?,?,?,?&gt;) Class.forName(mapperClassName)
     *                                                      .getDeclaredConstructor()
     *                                                      .newInstance();
     * </pre>
     */
    private Mapper<Long, String, Object, Object> loadMapper(String className)
            throws ReflectiveOperationException {
        log.info("Loading mapper class: " + className);
        return (Mapper<Long, String, Object, Object>)
                Class.forName(className)
                     .getDeclaredConstructor()
                     .newInstance();
    }

    // ── Skip partial first line ───────────────────────────────

    /**
     * Advances the channel position past the next {@code '\n'} character.
     * Used to skip the tail of a line that belongs to the previous split.
     */
    private void skipToNextLine(FileChannel chan) throws IOException {
        ByteBuffer buf = ByteBuffer.allocate(1);
        while (chan.read(buf) > 0) {
            buf.flip();
            byte b = buf.get();
            buf.clear();
            if (b == '\n') return;
        }
    }

    // ── Inner: buffered line reader ───────────────────────────

    /**
     * Efficient buffered line reader on top of {@link FileChannel}.
     *
     * <p>Reads {@code BUFFER_SIZE} bytes at a time from the channel and
     * exposes a {@link #readLine()} API that returns one UTF-8 line per call
     * (without the trailing newline).
     */
    private static final class LineReader {

        private final FileChannel chan;
        private final ByteBuffer  buf;
        private final long        fileSize;
        private boolean           eof = false;

        LineReader(FileChannel chan, int bufferSize, long fileSize) throws IOException {
            this.chan     = chan;
            this.buf      = ByteBuffer.allocate(bufferSize);
            this.fileSize = fileSize;
            buf.limit(0);  // mark buffer as empty
        }

        /**
         * Reads the next line from the channel.
         * @return the line text (no trailing newline), or {@code null} at EOF
         */
        String readLine() throws IOException {
            StringBuilder sb = new StringBuilder(256);

            while (true) {
                // Refill buffer if empty
                if (!buf.hasRemaining()) {
                    if (eof) return sb.length() > 0 ? sb.toString() : null;
                    buf.clear();
                    int n = chan.read(buf);
                    buf.flip();
                    if (n <= 0) {
                        eof = true;
                        return sb.length() > 0 ? sb.toString() : null;
                    }
                }

                byte b = buf.get();
                if (b == '\n') {
                    return sb.toString();  // line complete
                } else if (b != '\r') {   // skip carriage returns (Windows line endings)
                    sb.append((char) b);
                }
            }
        }

        /** Number of bytes currently held in the read-ahead buffer. */
        int bufferedBytes() {
            return buf.remaining();
        }

        boolean hasBufferedData() {
            return buf.hasRemaining();
        }
    }
}
