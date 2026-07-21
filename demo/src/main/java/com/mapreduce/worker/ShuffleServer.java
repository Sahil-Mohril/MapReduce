package com.mapreduce.worker;

import com.mapreduce.common.Packet;
import com.mapreduce.common.PacketCodec;
import com.mapreduce.common.PacketType;

import java.io.*;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Peer-to-peer data-plane server that runs alongside every Map worker.
 *
 * <p>This is deliberately a <em>separate</em> TCP listener from the worker's
 * control-plane connection to the Coordinator. Reduce workers open direct
 * connections here to fetch intermediate spill files — the Coordinator is
 * never in the data path, only the control path (it only hands out addresses).
 *
 * <h3>Protocol (one request per connection)</h3>
 * <pre>
 *   Reduce worker → FETCH_BUCKET { bucketId, taskIds (csv), intermediateDir }
 *   Map worker    → BUCKET_DATA  { taskId, lineCount }   (one per taskId, streamed)
 *                   ... raw UTF-8 line data follows immediately after each BUCKET_DATA header ...
 *   Map worker    → FETCH_COMPLETE {}
 * </pre>
 *
 * <p>Concurrency: each incoming connection is handled on its own thread from a
 * cached pool, so many Reduce workers can fetch from the same Map worker in
 * parallel without blocking each other.
 */
public final class ShuffleServer {

    private static final Logger log = Logger.getLogger(ShuffleServer.class.getName());

    private final int            port;
    private final ExecutorService pool = Executors.newCachedThreadPool(r -> {
        Thread t = new Thread(r, "shuffle-handler");
        t.setDaemon(true);
        return t;
    });

    private volatile ServerSocket serverSocket;
    private volatile boolean      running = true;

    public ShuffleServer(int port) {
        this.port = port;
    }

    /** Binds the listening socket and returns the actual bound port (useful if {@code port == 0}). */
    public int start() throws IOException {
        serverSocket = new ServerSocket(port);
        int boundPort = serverSocket.getLocalPort();
        log.info("ShuffleServer listening on port " + boundPort);

        Thread acceptThread = new Thread(this::acceptLoop, "shuffle-accept");
        acceptThread.setDaemon(true);
        acceptThread.start();

        return boundPort;
    }

    private void acceptLoop() {
        while (running) {
            try {
                Socket client = serverSocket.accept();
                pool.submit(() -> handleFetchRequest(client));
            } catch (IOException e) {
                if (running) log.log(Level.WARNING, "Accept loop error", e);
            }
        }
    }

    // ── FETCH_BUCKET handler ──────────────────────────────────

    private void handleFetchRequest(Socket socket) {
        try (socket;
             InputStream  in  = new BufferedInputStream(socket.getInputStream());
             OutputStream out = new BufferedOutputStream(socket.getOutputStream())) {

            Packet req = PacketCodec.read(in);
            if (req.getType() != PacketType.FETCH_BUCKET) {
                log.warning("Expected FETCH_BUCKET, got " + PacketType.name(req.getType()));
                return;
            }

            int    bucketId        = Integer.parseInt(req.get("bucketId"));
            String intermediateDir = req.get("intermediateDir");
            List<String> taskIds   = List.of(req.get("taskIds", "").split(","));

            log.info(String.format(
                    "FETCH_BUCKET request: bucket=%d taskIds=%s from %s",
                    bucketId, taskIds, socket.getRemoteSocketAddress()));

            long totalLines = 0;
            for (String taskId : taskIds) {
                if (taskId.isBlank()) continue;
                totalLines += streamBucketFile(out, intermediateDir, taskId, bucketId);
            }

            PacketCodec.write(out, new Packet(PacketType.FETCH_COMPLETE,
                    Map.of("totalLines", String.valueOf(totalLines))));
            out.flush();

            log.info(String.format("Served bucket=%d to %s: %d total lines",
                    bucketId, socket.getRemoteSocketAddress(), totalLines));

        } catch (IOException e) {
            log.log(Level.WARNING, "Error serving fetch request", e);
        }
    }

    /**
     * Streams a single {@code part-<bucketId>.txt} spill file to the
     * requesting reduce worker.
     *
     * <p>Wire format per file:
     * <pre>
     *   BUCKET_DATA packet { taskId, lineCount }
     *   &lt;raw UTF-8 bytes of the file content, lineCount lines&gt;
     * </pre>
     * If the spill file doesn't exist (e.g. the task produced zero records
     * for this bucket), a {@code BUCKET_DATA} packet with {@code lineCount=0}
     * is still sent so the receiver's protocol state machine stays in sync.
     */
    private long streamBucketFile(OutputStream out, String intermediateDir,
                                  String taskId, int bucketId) throws IOException {
        Path spillFile = Paths.get(intermediateDir, taskId, "part-" + bucketId + ".txt");

        if (!Files.exists(spillFile)) {
            PacketCodec.write(out, new Packet(PacketType.BUCKET_DATA,
                    Map.of("taskId", taskId, "lineCount", "0", "byteLength", "0")));
            return 0;
        }

        byte[] content = Files.readAllBytes(spillFile);
        long lineCount = content.length == 0 ? 0
                : new String(content, StandardCharsets.UTF_8).lines().count();

        PacketCodec.write(out, new Packet(PacketType.BUCKET_DATA,
                Map.of("taskId", taskId,
                       "lineCount", String.valueOf(lineCount),
                       "byteLength", String.valueOf(content.length))));
        out.write(content);

        return lineCount;
    }

    // ── Lifecycle ─────────────────────────────────────────────

    public void stop() {
        running = false;
        try { if (serverSocket != null) serverSocket.close(); } catch (IOException ignored) {}
        pool.shutdownNow();
    }

    public int getPort() { return port; }
}
