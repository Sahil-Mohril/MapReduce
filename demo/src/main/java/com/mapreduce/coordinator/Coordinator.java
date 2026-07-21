package com.mapreduce.coordinator;

import com.mapreduce.common.*;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Phase-4 Coordinator.
 *
 * <p>Adds to Phase-1 (networking/heartbeat), Phase-2 (splitting/map dispatch),
 * and Phase-3 (shuffle matchmaking):
 * <ul>
 *   <li><b>Reducer class propagation</b> — every {@code ReduceTask} now carries
 *       the user's {@code reducerClassName}, exactly like {@code MapTask}
 *       carries {@code mapperClassName}.</li>
 *   <li><b>Job benchmark tracking</b> — a {@link BenchmarkReport} records map
 *       and reduce task completions per worker, plus network bytes shuffled.</li>
 *   <li><b>Job completion + report</b> — once every reduce bucket reports
 *       success, prints the full benchmark report and broadcasts
 *       {@code SHUTDOWN} to every worker, then stops the Coordinator's own
 *       accept loop.</li>
 * </ul>
 */
public class Coordinator {

    // ── Configuration ─────────────────────────────────────────
    public static final int  COORDINATOR_PORT   = 9090;
    private static final long TICK_INTERVAL_MS  = 2_000L;
    private static final long DEAD_THRESHOLD_MS = 6_000L;

    private static final Logger log = Logger.getLogger(Coordinator.class.getName());

    // ── Phase-1 state ─────────────────────────────────────────
    final ConcurrentHashMap<WorkerId, Long>       lastSeen = new ConcurrentHashMap<>();
    final ConcurrentHashMap<WorkerId, WorkerInfo> workers  = new ConcurrentHashMap<>();

    // ── Phase-2 state ─────────────────────────────────────────
    private final TaskQueue taskQueue = new TaskQueue();
    private final BlockingQueue<WorkerId> reQueuedWorkers = new LinkedBlockingQueue<>();

    /** Where map-task intermediate spill files are written; needed by GET_MAP_LOCATIONS replies. */
    private volatile String intermediateDir = "/tmp/mapreduce";

    // ── Phase-3 state ─────────────────────────────────────────

    /** taskId -> the worker that successfully completed it. Used to answer GET_MAP_LOCATIONS. */
    private final ConcurrentHashMap<String, WorkerId> taskCompletedBy = new ConcurrentHashMap<>();

    /** Fires MAP_PHASE_COMPLETE exactly once. */
    private volatile boolean mapPhaseCompleteAnnounced = false;

    /** R — total number of reduce buckets, set when splits are loaded. */
    private volatile int numReduceTasks = 0;

    /** Where each reduce worker should write its final output. */
    private volatile String reduceOutputDir = "/tmp/mapreduce-reduce-out";

    /** Bucket IDs 0..R-1 still waiting to be claimed by a reduce worker. */
    private final BlockingQueue<Integer> pendingBuckets = new LinkedBlockingQueue<>();

    /** How many buckets have finished reducing. */
    private final AtomicInteger bucketsCompleted = new AtomicInteger(0);

    // ── Phase-4 state ─────────────────────────────────────────

    /** Fully-qualified user Reducer class, propagated into every ReduceTask. */
    private volatile String reducerClassName;

    /** Job-wide benchmark accumulator: timing, network bytes, per-worker task counts. */
    private final BenchmarkReport benchmark = new BenchmarkReport();

    /** Fires the final report + cluster shutdown exactly once. */
    private volatile boolean jobCompleteAnnounced = false;

    /** Latch the test harness / main() can wait on for full job completion. */
    private final CountDownLatch jobCompleteLatch = new CountDownLatch(1);

    private final ScheduledExecutorService scheduler =
            Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "heartbeat-monitor");
                t.setDaemon(true);
                return t;
            });

    private final ExecutorService workerHandlers =
            Executors.newCachedThreadPool(r -> {
                Thread t = new Thread(r);
                t.setDaemon(true);
                return t;
            });

    volatile boolean running = true;
    private volatile ServerSocket serverSocket;

    // ── Bootstrap ─────────────────────────────────────────────

    public static void main(String[] args) throws Exception {
        if (args.length < 3) {
            System.err.println("Usage: Coordinator <inputFile> <mapperClass> <reducerClass> "
                    + "[splitMB] [numReducers] [intermediateDir] [reduceOutputDir]");
            System.exit(1);
        }
        String inputFile       = args[0];
        String mapperClass     = args[1];
        String reducerClass    = args[2];
        long   splitBytes      = args.length > 3 ? Long.parseLong(args[3]) * 1024 * 1024
                                                  : InputSplitter.DEFAULT_SPLIT_BYTES;
        int    numReducers     = args.length > 4 ? Integer.parseInt(args[4]) : 3;
        String intermediate    = args.length > 5 ? args[5] : System.getProperty("java.io.tmpdir") + "/mapreduce";
        String reduceOutDir    = args.length > 6 ? args[6] : System.getProperty("java.io.tmpdir") + "/mapreduce-reduce-out";

        Coordinator coordinator = new Coordinator();
        coordinator.reduceOutputDir  = reduceOutDir;
        coordinator.reducerClassName = reducerClass;
        coordinator.loadSplits(inputFile, mapperClass, splitBytes, numReducers, intermediate);
        coordinator.start();
    }

    // ── Split loading ─────────────────────────────────────────

    public void loadSplits(String inputFile, String mapperClass, long splitBytes,
                           int numReducers, String intermediateDir) throws IOException {
        InputSplitter splitter = new InputSplitter(splitBytes, mapperClass,
                                                    numReducers, intermediateDir);
        List<MapTask> tasks = splitter.split(inputFile);
        taskQueue.enqueueAll(tasks);

        this.numReduceTasks  = numReducers;
        this.intermediateDir = intermediateDir;
        for (int b = 0; b < numReducers; b++) pendingBuckets.offer(b);

        log.info("Loaded " + tasks.size() + " splits, " + numReducers + " reduce buckets. "
                + taskQueue.statusSummary());
    }

    /** Lets the caller set the reducer class without going through main()'s argv parsing (used by tests). */
    public void setReducerClassName(String reducerClassName) {
        this.reducerClassName = reducerClassName;
    }

    // ── Main accept loop ──────────────────────────────────────

    public void start() throws IOException {
        scheduler.scheduleAtFixedRate(this::heartbeatCheck,
                TICK_INTERVAL_MS, TICK_INTERVAL_MS, TimeUnit.MILLISECONDS);

        log.info("Coordinator listening on port " + COORDINATOR_PORT);
        serverSocket = new ServerSocket(COORDINATOR_PORT);

        try {
            while (running) {
                Socket client = serverSocket.accept();
                workerHandlers.submit(() -> handleWorkerConnection(client));
            }
        } catch (java.net.SocketException e) {
            if (running) throw e;   // unexpected — rethrow. Otherwise this is our own clean shutdown.
            log.info("Coordinator accept loop stopped (cluster shutdown).");
        } finally {
            try { serverSocket.close(); } catch (IOException ignored) {}
        }
    }

    /** Blocks until the full job (map + shuffle + reduce) has completed. */
    public void awaitJobCompletion() throws InterruptedException {
        jobCompleteLatch.await();
    }

    public boolean awaitJobCompletion(long timeout, TimeUnit unit) throws InterruptedException {
        return jobCompleteLatch.await(timeout, unit);
    }

    // ── Per-worker connection loop ────────────────────────────

    private void handleWorkerConnection(Socket socket) {
        String remote = socket.getRemoteSocketAddress().toString();
        log.info("New connection from " + remote);
        WorkerInfo info = null;

        try {
            InputStream  in  = socket.getInputStream();
            OutputStream out = socket.getOutputStream();

            Packet first = PacketCodec.read(in);
            if (first.getType() != PacketType.REGISTER_WORKER) {
                log.warning("Expected REGISTER_WORKER from " + remote);
                socket.close();
                return;
            }
            info = registerWorker(first, socket, out);

            // Try to give it map work immediately (no-op if map phase already done)
            tryAssignMapTask(info);

            while (running && !socket.isClosed()) {
                Packet pkt = PacketCodec.read(in);
                dispatch(pkt, info);
            }

        } catch (EOFException | SocketException e) {
            String wid = (info != null) ? info.getId().toString() : remote;
            log.info("Worker " + wid + " disconnected: " + e.getMessage());
            if (info != null) handleDisconnect(info);
        } catch (IOException e) {
            log.log(Level.WARNING, "I/O error on connection " + remote, e);
            if (info != null) handleDisconnect(info);
        }
    }

    // ── REGISTER_WORKER ───────────────────────────────────────

    private WorkerInfo registerWorker(Packet pkt, Socket socket, OutputStream out)
            throws IOException {
        String rawId       = pkt.get("workerId");
        String host        = pkt.get("host", socket.getInetAddress().getHostAddress());
        int    port        = Integer.parseInt(pkt.get("port", "0"));
        int    shufflePort = Integer.parseInt(pkt.get("shufflePort", "-1"));

        WorkerId   id   = (rawId != null) ? WorkerId.of(rawId) : WorkerId.generate();
        WorkerInfo info = new WorkerInfo(id, host, port, socket, out);
        info.setPeerPort(shufflePort);

        workers.put(id, info);
        lastSeen.put(id, System.currentTimeMillis());
        log.info("Registered worker: " + info);

        PacketCodec.write(out, new Packet(PacketType.ACK_REGISTER,
                Map.of("workerId", id.toString(), "status", "OK")));
        return info;
    }

    // ── Packet dispatcher ─────────────────────────────────────

    private void dispatch(Packet pkt, WorkerInfo info) {
        switch (pkt.getType()) {
            case PacketType.HEARTBEAT            -> handleHeartbeat(info);
            case PacketType.TASK_COMPLETE        -> handleTaskComplete(pkt, info);
            case PacketType.TASK_FAILED          -> handleTaskFailed(pkt, info);
            case PacketType.GET_MAP_LOCATIONS    -> handleGetMapLocations(info);
            case PacketType.REDUCE_TASK_COMPLETE -> handleReduceComplete(pkt, info);
            case PacketType.REDUCE_TASK_FAILED   -> handleReduceFailed(pkt, info);
            default -> log.warning("Unexpected packet "
                    + PacketType.name(pkt.getType()) + " from " + info.getId());
        }
    }

    private void handleHeartbeat(WorkerInfo info) {
        lastSeen.put(info.getId(), System.currentTimeMillis());
        info.touch();
        log.fine("Heartbeat from " + info.getId());
    }

    // ── TASK_COMPLETE (map task) ──────────────────────────────

    private void handleTaskComplete(Packet pkt, WorkerInfo info) {
        String taskId = pkt.get("taskId", "<none>");
        log.info("TASK_COMPLETE: taskId=" + taskId + " worker=" + info.getId());

        taskQueue.markComplete(taskId, info.getId());
        taskCompletedBy.put(taskId, info.getId());   // remember for shuffle lookup
        benchmark.recordMapTaskComplete(info.getId());
        logProgress();

        if (taskQueue.allComplete()) {
            announceMapPhaseCompleteIfNeeded();
            return;   // map phase done — stop handing out map work
        }

        tryAssignMapTask(info);
    }

    private void handleTaskFailed(Packet pkt, WorkerInfo info) {
        String taskId = pkt.get("taskId", "<none>");
        String reason = pkt.get("reason", "unknown");
        log.warning("TASK_FAILED: taskId=" + taskId + " worker=" + info.getId() + " reason=" + reason);

        taskQueue.markFailed(taskId, info.getId(), reason);
        logProgress();
        tryAssignMapTask(info);
    }

    // ── Map task dispatch ──────────────────────────────────────

    private void tryAssignMapTask(WorkerInfo worker) {
        MapTask task = taskQueue.assignNext(worker.getId());
        if (task == null) {
            log.fine("No pending map tasks for worker " + worker.getId());
            return;
        }
        try {
            PacketCodec.write(worker.getOut(), new Packet(PacketType.ASSIGN_TASK, task.toPayload()));
            log.info("Sent " + task + " -> worker " + worker.getId());
        } catch (IOException e) {
            log.warning("Failed to send task " + task.getTaskId() + ": " + e.getMessage());
            taskQueue.markFailed(task.getTaskId(), worker.getId(), "send failure");
        }
    }

    // ── Map-phase completion broadcast ────────────────────────

    private synchronized void announceMapPhaseCompleteIfNeeded() {
        if (mapPhaseCompleteAnnounced) return;
        if (!taskQueue.allComplete()) return;

        mapPhaseCompleteAnnounced = true;
        log.info(">>> ALL MAP TASKS COMPLETE — broadcasting MAP_PHASE_COMPLETE <<<");

        for (WorkerInfo w : workers.values()) {
            if (!w.isAlive()) continue;
            try {
                PacketCodec.write(w.getOut(), new Packet(PacketType.MAP_PHASE_COMPLETE,
                        Map.of("numReduceTasks", String.valueOf(numReduceTasks))));
            } catch (IOException e) {
                log.warning("Failed to notify worker " + w.getId() + " of map-phase completion: "
                        + e.getMessage());
            }
        }
    }

    // ── GET_MAP_LOCATIONS (shuffle matchmaking) ───────────────

    private void handleGetMapLocations(WorkerInfo requester) {
        log.info("GET_MAP_LOCATIONS requested by " + requester.getId());

        Map<WorkerId, List<String>> byWorker = new java.util.HashMap<>();
        for (Map.Entry<String, WorkerId> e : taskCompletedBy.entrySet()) {
            byWorker.computeIfAbsent(e.getValue(), k -> new ArrayList<>()).add(e.getKey());
        }

        List<MapWorkerLocation> locations = new ArrayList<>();
        for (Map.Entry<WorkerId, List<String>> e : byWorker.entrySet()) {
            WorkerInfo w = workers.get(e.getKey());
            if (w == null) continue;
            if (w.getPeerPort() <= 0) continue;

            locations.add(new MapWorkerLocation(
                    w.getId(), w.getHost(), w.getPeerPort(), e.getValue(), intermediateDir));
        }

        String encoded = MapWorkerLocation.encodeAll(locations);

        try {
            PacketCodec.write(requester.getOut(), new Packet(PacketType.MAP_LOCATIONS_REPLY,
                    Map.of("count", String.valueOf(locations.size()), "locations", encoded)));
            log.info("Sent MAP_LOCATIONS_REPLY (" + locations.size() + " workers) to " + requester.getId());
        } catch (IOException e) {
            log.warning("Failed to send MAP_LOCATIONS_REPLY to " + requester.getId()
                    + ": " + e.getMessage());
        }

        tryAssignReduceTask(requester);
    }

    // ── Reduce task dispatch ───────────────────────────────────

    public void tryAssignReduceTask(WorkerInfo worker) {
        if (!mapPhaseCompleteAnnounced) {
            log.fine("Map phase not yet complete — withholding reduce task from " + worker.getId());
            return;
        }
        Integer bucket = pendingBuckets.poll();
        if (bucket == null) {
            log.fine("No pending reduce buckets for worker " + worker.getId());
            return;
        }

        ReduceTask rt = new ReduceTask("reduce-" + bucket, bucket, numReduceTasks,
                                        reduceOutputDir, reducerClassName);
        try {
            PacketCodec.write(worker.getOut(), new Packet(PacketType.ASSIGN_REDUCE_TASK, rt.toPayload()));
            log.info("Sent " + rt + " -> worker " + worker.getId());
        } catch (IOException e) {
            log.warning("Failed to send reduce task to " + worker.getId() + ": " + e.getMessage());
            pendingBuckets.offer(bucket);
        }
    }

    // ── REDUCE_TASK_COMPLETE / FAILED ──────────────────────────

    /**
     * A reduce worker finished its bucket. The payload now carries the
     * shuffle+reduce metrics ({@code networkBytes}, {@code inputRecords},
     * {@code outputRecords}, {@code uniqueKeys}) gathered by
     * {@code ReduceTaskExecutor}, which feed straight into the
     * {@link BenchmarkReport}.
     *
     * <p>Once every bucket (0..R-1) has reported success, this triggers
     * {@link #announceJobCompleteIfNeeded()} — the final report + cluster
     * shutdown.
     */
    private void handleReduceComplete(Packet pkt, WorkerInfo info) {
        String taskId = pkt.get("taskId", "<none>");
        long networkBytes  = Long.parseLong(pkt.get("networkBytes",  "0"));
        long inputRecords  = Long.parseLong(pkt.get("inputRecords",  "0"));
        long outputRecords = Long.parseLong(pkt.get("outputRecords", "0"));
        long uniqueKeys    = Long.parseLong(pkt.get("uniqueKeys",    "0"));

        int count = bucketsCompleted.incrementAndGet();
        benchmark.recordReduceTaskComplete(info.getId(), networkBytes,
                inputRecords, outputRecords, uniqueKeys);

        log.info(String.format(
                "REDUCE_TASK_COMPLETE: %s by %s (%d/%d buckets done) — %d keys, %d bytes shuffled",
                taskId, info.getId(), count, numReduceTasks, uniqueKeys, networkBytes));

        if (count >= numReduceTasks) {
            announceJobCompleteIfNeeded();
        } else {
            tryAssignReduceTask(info);
        }
    }

    private void handleReduceFailed(Packet pkt, WorkerInfo info) {
        String taskId = pkt.get("taskId", "<none>");
        String reason = pkt.get("reason", "unknown");
        log.warning("REDUCE_TASK_FAILED: " + taskId + " by " + info.getId() + " reason=" + reason);

        try {
            int bucket = Integer.parseInt(taskId.substring(taskId.lastIndexOf('-') + 1));
            pendingBuckets.offer(bucket);
            log.info("Re-queued bucket " + bucket);
        } catch (Exception ex) {
            log.severe("Could not parse bucket ID from failed task: " + taskId);
        }
    }

    // ── Job completion: benchmark report + cluster shutdown ───

    /**
     * Fires exactly once: once every reduce bucket has completed, this
     * <ol>
     *   <li>Freezes the benchmark clock and prints the full report.</li>
     *   <li>Broadcasts {@code SHUTDOWN} to every live worker, so they close
     *       their {@code ShuffleServer} and control-plane connections cleanly.</li>
     *   <li>Stops the Coordinator's own accept loop and releases
     *       {@link #jobCompleteLatch} so {@code main()} / test harnesses can
     *       return.</li>
     * </ol>
     */
    private synchronized void announceJobCompleteIfNeeded() {
        if (jobCompleteAnnounced) return;
        if (bucketsCompleted.get() < numReduceTasks) return;

        jobCompleteAnnounced = true;
        benchmark.markJobComplete();

        log.info(">>> ALL REDUCE TASKS COMPLETE — JOB FINISHED <<<");
        System.out.println(benchmark.render());

        log.info("Broadcasting SHUTDOWN to all workers and stopping cluster…");
        for (WorkerInfo w : workers.values()) {
            try {
                PacketCodec.write(w.getOut(), new Packet(PacketType.SHUTDOWN));
            } catch (IOException e) {
                log.warning("Failed to send SHUTDOWN to " + w.getId() + ": " + e.getMessage());
            }
        }

        shutdownCluster();
        jobCompleteLatch.countDown();
    }

    /** Stops the Coordinator's accept loop and background executors. */
    private void shutdownCluster() {
        running = false;
        try { if (serverSocket != null) serverSocket.close(); } catch (IOException ignored) {}
        scheduler.shutdownNow();
        workerHandlers.shutdownNow();
        log.info("Coordinator shut down.");
    }

    // ── Heartbeat monitor ──────────────────────────────────────

    public void heartbeatCheck() {
        long now = System.currentTimeMillis();
        for (Map.Entry<WorkerId, Long> entry : lastSeen.entrySet()) {
            WorkerId id      = entry.getKey();
            long     silence = now - entry.getValue();

            if (silence > DEAD_THRESHOLD_MS) {
                WorkerInfo info = workers.get(id);
                if (info != null && info.markDead()) {
                    log.warning(String.format(
                            "Worker %s DEAD (silent %d ms). Re-queuing its map tasks.", id, silence));
                    taskQueue.requeueTasksForDeadWorker(id);
                    reQueuedWorkers.offer(id);
                    cleanupWorker(id, info);
                }
            }
        }
    }

    private void handleDisconnect(WorkerInfo info) {
        if (info.markDead()) {
            log.info("Worker " + info.getId() + " DEAD (disconnect). Re-queuing tasks.");
            taskQueue.requeueTasksForDeadWorker(info.getId());
            reQueuedWorkers.offer(info.getId());
        }
        cleanupWorker(info.getId(), info);
    }

    private void cleanupWorker(WorkerId id, WorkerInfo info) {
        lastSeen.remove(id);
        workers.remove(id);
        try { info.getSocket().close(); } catch (IOException ignored) {}
        log.info("Cleaned up worker " + id + ". Live workers: " + workers.size());
    }

    private void logProgress() {
        log.info(taskQueue.statusSummary());
    }

    // ── Public accessors ──────────────────────────────────────

    public int        getLiveWorkerCount()              { return workers.size(); }
    public TaskQueue  getTaskQueue()                     { return taskQueue; }
    public BlockingQueue<WorkerId> getReQueuedWorkers()  { return reQueuedWorkers; }
    public ConcurrentHashMap<WorkerId, WorkerInfo> getWorkers() { return workers; }
    public boolean     isMapPhaseComplete()              { return mapPhaseCompleteAnnounced; }
    public boolean     isJobComplete()                   { return jobCompleteAnnounced; }
    public int         getBucketsCompleted()             { return bucketsCompleted.get(); }
    public int         getNumReduceTasks()               { return numReduceTasks; }
    public BenchmarkReport getBenchmarkReport()           { return benchmark; }
}
