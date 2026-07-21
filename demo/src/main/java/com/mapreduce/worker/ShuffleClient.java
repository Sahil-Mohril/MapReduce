package com.mapreduce.worker;

import com.mapreduce.common.MapWorkerLocation;
import com.mapreduce.common.Packet;
import com.mapreduce.common.PacketCodec;
import com.mapreduce.common.PacketType;

import java.io.*;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Reduce-worker-side shuffle client.
 *
 * <p>
 * Given a bucket ID and a list of {@link MapWorkerLocation}s, opens one
 * concurrent TCP connection per Map worker, requests that worker's slice of
 * the bucket (across every {@link com.mapreduce.common.MapTask} it completed),
 * and merges all the records into a single in-memory list.
 *
 * <h3>Concurrency model</h3>
 * Each Map-worker fetch runs on its own thread from a bounded pool so that a
 * slow or unreachable worker doesn't block the others. Failures from
 * individual workers are collected and surfaced after all fetches finish (or
 * time out), rather than aborting the whole shuffle on the first error.
 */
public final class ShuffleClient {

    private static final Logger log = Logger.getLogger(ShuffleClient.class.getName());

    /** Per-connection socket timeout while waiting for a Map worker to respond. */
    private static final int FETCH_TIMEOUT_MS = 30_000;

    /**
     * Cap on concurrent outbound connections, to avoid file-descriptor exhaustion
     * when fetching from very large clusters.
     */
    private static final int MAX_CONCURRENT_FETCHES = 32;

    private final int bucketId;

    public ShuffleClient(int bucketId) {
        this.bucketId = bucketId;
    }

    /**
     * One raw intermediate record pulled across the network, before sorting.
     */
    public record IntermediateRecord(String key, String value) {
    }

    /**
     * Fetches this client's bucket from every map worker location, in parallel.
     *
     * @param locations the map workers to fetch from (from
     *                  {@code GET_MAP_LOCATIONS})
     * @return all intermediate records merged from every worker (unsorted)
     * @throws ShuffleException if any worker fetch fails and cannot be tolerated
     */
    public List<IntermediateRecord> fetchAll(List<MapWorkerLocation> locations)
            throws ShuffleException {

        if (locations.isEmpty()) {
            log.info("No map worker locations to fetch from for bucket " + bucketId);
            return List.of();
        }

        int parallelism = Math.min(MAX_CONCURRENT_FETCHES, locations.size());
        ExecutorService pool = Executors.newFixedThreadPool(parallelism, r -> {
            Thread t = new Thread(r, "shuffle-fetch");
            t.setDaemon(true);
            return t;
        });

        try {
            List<Future<List<IntermediateRecord>>> futures = new ArrayList<>();
            for (MapWorkerLocation loc : locations) {
                futures.add(pool.submit(() -> fetchFromWorker(loc)));
            }

            List<IntermediateRecord> merged = new ArrayList<>();
            List<String> failures = new ArrayList<>();

            for (int i = 0; i < futures.size(); i++) {
                MapWorkerLocation loc = locations.get(i);
                try {
                    List<IntermediateRecord> records = futures.get(i).get(
                            FETCH_TIMEOUT_MS, TimeUnit.MILLISECONDS);
                    merged.addAll(records);
                    log.info(String.format("Fetched %d records from %s for bucket %d",
                            records.size(), loc.getWorkerId(), bucketId));
                } catch (Exception e) {
                    String msg = "Failed to fetch from " + loc.getWorkerId()
                            + " (" + loc.getHost() + ":" + loc.getShufflePort() + "): "
                            + e.getMessage();
                    log.log(Level.WARNING, msg);
                    failures.add(msg);
                }
            }

            if (!failures.isEmpty()) {
                // In a production system this would trigger a retry against the
                // Coordinator's re-queue mechanism. For Phase 3 we surface a clear
                // exception so the caller (ReduceTaskExecutor) can fail the task
                // and let the Coordinator's existing TASK_FAILED/retry path handle it.
                throw new ShuffleException(
                        "Shuffle incomplete for bucket " + bucketId + ": "
                                + failures.size() + " of " + locations.size() + " workers failed.\n"
                                + String.join("\n", failures));
            }

            log.info(String.format("Shuffle complete for bucket %d: %d total records from %d workers",
                    bucketId, merged.size(), locations.size()));
            return merged;

        } finally {
            pool.shutdownNow();
        }
    }

    // ── Single-worker fetch ────────────────────────────────────

    /**
     * Opens one TCP connection to a single Map worker's {@link ShuffleServer}
     * and pulls every record matching {@link #bucketId} across all of that
     * worker's completed task IDs.
     */
    private List<IntermediateRecord> fetchFromWorker(MapWorkerLocation loc) throws IOException {
        List<IntermediateRecord> records = new ArrayList<>();

        try (Socket socket = new Socket()) {
            socket.connect(new java.net.InetSocketAddress(loc.getHost(), loc.getShufflePort()),
                    FETCH_TIMEOUT_MS);
            socket.setSoTimeout(FETCH_TIMEOUT_MS);

            try (InputStream in = new BufferedInputStream(socket.getInputStream());
                    OutputStream out = new BufferedOutputStream(socket.getOutputStream())) {

                // ── Send FETCH_BUCKET request ──────────────────
                String taskIdsCsv = String.join(",", loc.getCompletedTaskIds());
                Packet req = new Packet(PacketType.FETCH_BUCKET, Map.of(
                        "bucketId", String.valueOf(bucketId),
                        "taskIds", taskIdsCsv,
                        "intermediateDir", loc.getIntermediateDir()));
                PacketCodec.write(out, req);
                out.flush();

                // ── Read streamed BUCKET_DATA frames until FETCH_COMPLETE ──
                while (true) {
                    Packet resp = PacketCodec.read(in);

                    if (resp.getType() == PacketType.FETCH_COMPLETE) {
                        break;
                    } else if (resp.getType() == PacketType.BUCKET_DATA) {
                        int byteLength = Integer.parseInt(resp.get("byteLength", "0"));
                        if (byteLength > 0) {
                            byte[] payload = readExactly(in, byteLength);
                            parseRecords(payload, records);
                        }
                    } else {
                        throw new IOException("Unexpected packet during shuffle: "
                                + PacketType.name(resp.getType()));
                    }
                }
            }
        }

        return records;
    }

    /** Reads exactly {@code n} bytes from the stream, blocking as needed. */
    private byte[] readExactly(InputStream in, int n) throws IOException {
        byte[] buf = new byte[n];
        int read = 0;
        while (read < n) {
            int r = in.read(buf, read, n - read);
            if (r == -1)
                throw new EOFException("Stream closed mid-transfer");
            read += r;
        }
        return buf;
    }

    /** Parses tab-separated {@code key\tvalue} lines into records. */
    private void parseRecords(byte[] payload, List<IntermediateRecord> out) {
        String text = new String(payload, StandardCharsets.UTF_8);

        text.lines().forEach(line -> {
            int tab = line.indexOf('\t');
            if (tab < 0)
                return;

            out.add(new IntermediateRecord(
                    line.substring(0, tab),
                    line.substring(tab + 1)));
        });
    }

    /** Thrown when one or more map workers could not be reached during shuffle. */
    public static final class ShuffleException extends Exception {
        public ShuffleException(String message) {
            super(message);
        }
    }
}
