package com.mapreduce.worker;

import com.mapreduce.common.*;

import java.io.*;
import java.net.Socket;
import java.net.SocketException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Phase-4 Worker.
 *
 * <p>Extends Phase-2 (map task execution) and Phase-3 (shuffle) with:
 * <ul>
 *   <li>Starts a {@link ShuffleServer} on a separate port at boot, so it can
 *       serve intermediate spill files to reduce workers regardless of what
 *       role it ends up playing.</li>
 *   <li>Registers its shuffle port with the Coordinator alongside the normal
 *       control-plane registration.</li>
 *   <li>Handles {@code MAP_PHASE_COMPLETE} — once every map task is done, this
 *       worker may request reduce work.</li>
 *   <li>Handles {@code ASSIGN_REDUCE_TASK} — delegates the full shuffle, sort,
 *       reduce, and final-output-write pipeline to {@link ReduceTaskExecutor},
 *       then reports completion with benchmark metrics attached.</li>
 *   <li>Handles {@code SHUTDOWN} — closes its {@code ShuffleServer} and
 *       control-plane connection cleanly once the Coordinator announces the
 *       job is fully complete.</li>
 * </ul>
 *
 * <p>Every worker process can act as both a map worker and a reduce worker
 * over its lifetime — this mirrors real MapReduce clusters where machines are
 * fungible compute, not statically typed as "mappers" or "reducers".
 */
public class Worker {

    private static final Logger log = Logger.getLogger(Worker.class.getName());

    private static final long HEARTBEAT_INTERVAL_MS  = 2_000L;
    private static final int  CONNECT_RETRY_LIMIT    = 5;
    private static final long CONNECT_RETRY_DELAY_MS = 2_000L;

    // ── State ─────────────────────────────────────────────────

    private final String   coordinatorHost;
    private final int      coordinatorPort;
    private final WorkerId id;

    private Socket           socket;
    private OutputStream     out;
    private InputStream      in;
    private volatile boolean running = true;

    private final ShuffleServer shuffleServer;
    private volatile int        shufflePort = -1;

    /** Single-threaded executor for map tasks — one at a time per worker process. */
    private final ExecutorService taskExecutor =
            Executors.newSingleThreadExecutor(r -> namedDaemon(r, "map-executor"));

    /** Separate executor for reduce tasks so a reduce fetch doesn't block map work. */
    private final ExecutorService reduceExecutor =
            Executors.newSingleThreadExecutor(r -> namedDaemon(r, "reduce-executor"));

    private final ScheduledExecutorService heartbeatExecutor =
            Executors.newSingleThreadScheduledExecutor(r -> namedDaemon(r, "heartbeat-sender"));

    private static Thread namedDaemon(Runnable r, String name) {
        Thread t = new Thread(r, name);
        t.setDaemon(true);
        return t;
    }

    // ── Constructor / main ────────────────────────────────────

    public Worker(String coordinatorHost, int coordinatorPort) {
        this.coordinatorHost = coordinatorHost;
        this.coordinatorPort = coordinatorPort;
        this.id              = WorkerId.generate();
        this.shuffleServer    = new ShuffleServer(0);   // 0 = let the OS pick a free port
    }

    public static void main(String[] args) throws Exception {
        String host = args.length > 0 ? args[0] : "localhost";
        int    port = args.length > 1 ? Integer.parseInt(args[1]) : 9090;
        new Worker(host, port).start();
    }

    // ── Lifecycle ─────────────────────────────────────────────

    public void start() throws Exception {
        shufflePort = shuffleServer.start();   // start data-plane server first
        connect();
        register();
        startHeartbeat();
        listenForInbound();
    }

    // ── TCP connection ────────────────────────────────────────

    private void connect() throws Exception {
        IOException lastEx = null;
        for (int attempt = 1; attempt <= CONNECT_RETRY_LIMIT; attempt++) {
            try {
                log.info(String.format("Connecting to %s:%d (attempt %d/%d)",
                        coordinatorHost, coordinatorPort, attempt, CONNECT_RETRY_LIMIT));
                socket = new Socket(coordinatorHost, coordinatorPort);
                out    = new BufferedOutputStream(socket.getOutputStream());
                in     = new BufferedInputStream(socket.getInputStream());
                log.info("Connected.");
                return;
            } catch (IOException e) {
                lastEx = e;
                log.warning("Connection failed: " + e.getMessage());
                Thread.sleep(CONNECT_RETRY_DELAY_MS);
            }
        }
        throw new IOException("Cannot connect after " + CONNECT_RETRY_LIMIT + " attempts", lastEx);
    }

    // ── Registration ──────────────────────────────────────────

    private void register() throws IOException {
        Map<String, String> payload = Map.of(
                "workerId",    id.toString(),
                "host",        socket.getLocalAddress().getHostAddress(),
                "port",        String.valueOf(socket.getLocalPort()),
                "shufflePort", String.valueOf(shufflePort));
        PacketCodec.write(out, new Packet(PacketType.REGISTER_WORKER, payload));
        log.info("Sent REGISTER_WORKER id=" + id + " shufflePort=" + shufflePort);

        Packet ack = PacketCodec.read(in);
        if (ack.getType() != PacketType.ACK_REGISTER)
            throw new IOException("Expected ACK_REGISTER, got " + PacketType.name(ack.getType()));
        log.info("Registration ACK received.");
    }

    // ── Heartbeat ─────────────────────────────────────────────

    private void startHeartbeat() {
        heartbeatExecutor.scheduleAtFixedRate(this::sendHeartbeat,
                HEARTBEAT_INTERVAL_MS, HEARTBEAT_INTERVAL_MS, TimeUnit.MILLISECONDS);
        log.info("Heartbeat started (every " + HEARTBEAT_INTERVAL_MS + " ms).");
    }

    private void sendHeartbeat() {
        if (!running) return;
        try {
            PacketCodec.write(out, new Packet(PacketType.HEARTBEAT,
                    Map.of("workerId",  id.toString(),
                           "timestamp", String.valueOf(System.currentTimeMillis()))));
            log.fine("Heartbeat sent.");
        } catch (IOException e) {
            log.warning("Heartbeat failed: " + e.getMessage());
            initiateShutdown("heartbeat send failure");
        }
    }

    // ── Inbound packet loop ───────────────────────────────────

    private void listenForInbound() {
        log.info("Worker " + id + " ready.");
        try {
            while (running && !socket.isClosed()) {
                Packet pkt = PacketCodec.read(in);
                dispatchInbound(pkt);
            }
        } catch (EOFException | SocketException e) {
            log.info("Coordinator closed connection: " + e.getMessage());
        } catch (IOException e) {
            if (running) log.log(Level.WARNING, "Inbound read error", e);
        } finally {
            initiateShutdown("inbound loop ended");
        }
    }

    private void dispatchInbound(Packet pkt) {
        switch (pkt.getType()) {
            case PacketType.ASSIGN_TASK         -> handleAssignMapTask(pkt);
            case PacketType.MAP_PHASE_COMPLETE   -> handleMapPhaseComplete();
            case PacketType.ASSIGN_REDUCE_TASK   -> handleAssignReduceTask(pkt);
            case PacketType.MAP_LOCATIONS_REPLY  -> locationReplies.offer(pkt);
            case PacketType.SHUTDOWN             -> initiateShutdown("coordinator requested shutdown");
            default -> log.warning("Unexpected packet: " + PacketType.name(pkt.getType()));
        }
    }

    // ── ASSIGN_TASK (map) ─────────────────────────────────────

    private void handleAssignMapTask(Packet pkt) {
        MapTask task = MapTask.fromPayload(pkt.getPayload());
        log.info("Received ASSIGN_TASK: " + task);
        taskExecutor.submit(() -> runMapTask(task));
    }

    private void runMapTask(MapTask task) {
        log.info("Starting map execution: " + task.getTaskId());
        try {
            MapTaskExecutor executor = new MapTaskExecutor(task);
            long records = executor.execute();

            sendPacket(new Packet(PacketType.TASK_COMPLETE, Map.of(
                    "taskId",      task.getTaskId(),
                    "workerId",    id.toString(),
                    "recordCount", String.valueOf(records))));
            log.info("TASK_COMPLETE sent: " + task.getTaskId() + " records=" + records);

        } catch (Exception e) {
            log.log(Level.SEVERE, "Map task FAILED: " + task.getTaskId(), e);
            sendPacket(new Packet(PacketType.TASK_FAILED, Map.of(
                    "taskId",   task.getTaskId(),
                    "workerId", id.toString(),
                    "reason",   e.getClass().getSimpleName() + ": " + e.getMessage())));
        }
    }

    // ── MAP_PHASE_COMPLETE ─────────────────────────────────────

    /**
     * The Coordinator has announced every map task is done. This worker now
     * sends {@code GET_MAP_LOCATIONS} to learn where intermediate data lives;
     * the Coordinator treats that request as a readiness signal and pushes
     * back an {@code ASSIGN_REDUCE_TASK} for the next available bucket (see
     * {@code Coordinator.handleGetMapLocations}).
     */
    private void handleMapPhaseComplete() {
        log.info("Received MAP_PHASE_COMPLETE — requesting reduce work.");
        sendPacket(new Packet(PacketType.GET_MAP_LOCATIONS, Map.of("workerId", id.toString())));
    }

    // ── ASSIGN_REDUCE_TASK ─────────────────────────────────────

    /** Cached map-worker locations from the most recent MAP_LOCATIONS_REPLY. */
    private volatile List<MapWorkerLocation> cachedLocations = List.of();

    private void handleAssignReduceTask(Packet pkt) {
        ReduceTask task = ReduceTask.fromPayload(pkt.getPayload());
        log.info("Received ASSIGN_REDUCE_TASK: " + task);
        reduceExecutor.submit(() -> runReduceTask(task));
    }

    /**
     * Runs one reduce bucket end-to-end via {@link ReduceTaskExecutor}:
     *   1. GET_MAP_LOCATIONS round trip to learn where intermediate data lives.
     *   2. Shuffle + sort + reduce + write (delegated to ReduceTaskExecutor,
     *      which invokes the user's Reducer via reflection and writes
     *      part-r-&lt;bucketId&gt; to disk).
     *   3. Report REDUCE_TASK_COMPLETE with full benchmark metrics, or
     *      REDUCE_TASK_FAILED on any error.
     */
    private void runReduceTask(ReduceTask task) {
        log.info("Starting reduce execution: " + task);
        try {
            List<MapWorkerLocation> locations = fetchMapLocationsSync();
            log.info("Shuffling bucket " + task.getBucketId() + " from "
                    + locations.size() + " map worker(s).");

            ReduceTaskExecutor executor = new ReduceTaskExecutor(task);
            ReduceTaskExecutor.ReduceResult result = executor.execute(locations);

            sendPacket(new Packet(PacketType.REDUCE_TASK_COMPLETE, Map.of(
                    "taskId",        task.getTaskId(),
                    "workerId",      id.toString(),
                    "uniqueKeys",    String.valueOf(result.uniqueKeys()),
                    "inputRecords",  String.valueOf(result.inputRecords()),
                    "outputRecords", String.valueOf(result.outputRecords()),
                    "networkBytes",  String.valueOf(result.networkBytesIn()),
                    "outputFile",    result.outputFile().toString())));
            log.info("REDUCE_TASK_COMPLETE sent: " + task.getTaskId()
                    + " -> " + result.outputFile());

        } catch (Exception e) {
            log.log(Level.SEVERE, "Reduce task FAILED: " + task.getTaskId(), e);
            sendPacket(new Packet(PacketType.REDUCE_TASK_FAILED, Map.of(
                    "taskId",   task.getTaskId(),
                    "workerId", id.toString(),
                    "reason",   e.getClass().getSimpleName() + ": " + e.getMessage())));
        }
    }

    /**
     * Synchronous GET_MAP_LOCATIONS round trip used directly inside a reduce
     * task.
     *
     * <p>Note: in this single-connection design, GET_MAP_LOCATIONS requests
     * and ASSIGN_REDUCE_TASK pushes share the same socket as heartbeats and
     * map task traffic. A production system would use a dedicated request/
     * response correlation ID; here we rely on the Coordinator replying with
     * MAP_LOCATIONS_REPLY promptly and the single inbound-read loop dispatching
     * it to a waiting queue.
     */
    private final BlockingQueue<Packet> locationReplies = new LinkedBlockingQueue<>();

    private List<MapWorkerLocation> fetchMapLocationsSync() throws Exception {
        sendPacket(new Packet(PacketType.GET_MAP_LOCATIONS, Map.of("workerId", id.toString())));
        Packet reply = locationReplies.poll(30, TimeUnit.SECONDS);
        if (reply == null) throw new IOException("Timed out waiting for MAP_LOCATIONS_REPLY");
        List<MapWorkerLocation> locs = MapWorkerLocation.decodeAll(reply.get("locations", ""));
        cachedLocations = locs;
        return locs;
    }

    // ── Thread-safe send helper ───────────────────────────────

    private synchronized void sendPacket(Packet pkt) {
        try {
            PacketCodec.write(out, pkt);
        } catch (IOException e) {
            log.warning("Failed to send " + PacketType.name(pkt.getType()) + ": " + e.getMessage());
        }
    }

    // ── Shutdown ──────────────────────────────────────────────

    private synchronized void initiateShutdown(String reason) {
        if (!running) return;
        running = false;
        log.info("Shutting down worker " + id + " — " + reason);
        heartbeatExecutor.shutdownNow();
        taskExecutor.shutdownNow();
        reduceExecutor.shutdownNow();
        shuffleServer.stop();
        try { socket.close(); } catch (IOException ignored) {}
    }

    public WorkerId getId() { return id; }
}
