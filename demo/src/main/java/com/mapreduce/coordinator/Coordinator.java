// package com.mapreduce.coordinator;

// import com.mapreduce.common.*;

// import java.io.EOFException;
// import java.io.IOException;
// import java.io.InputStream;
// import java.io.OutputStream;
// import java.net.ServerSocket;
// import java.net.Socket;
// import java.net.SocketException;
// import java.util.Map;
// import java.util.concurrent.*;
// import java.util.logging.Level;
// import java.util.logging.Logger;

// /**
// * Phase-1 Coordinator.
// *
// * Responsibilities:
// * - Listens on {@code COORDINATOR_PORT} for incoming worker connections.
// * - Handles {@code REGISTER_WORKER} and {@code HEARTBEAT} packets from each
// * worker
// * on its own thread.
// * - Runs a {@link ScheduledExecutorService} every {@value #TICK_INTERVAL_MS}
// ms
// * to
// * detect workers that have not heartbeated within {@value #DEAD_THRESHOLD_MS}
// * ms
// * and marks them {@link WorkerStatus#DEAD}, then re-queues their tasks.
// */
// public class Coordinator {

// // ── Configuration ─────────────────────────────────────────
// public static final int COORDINATOR_PORT = 9090;
// private static final long TICK_INTERVAL_MS = 2_000L; // heartbeat-check
// cadence
// private static final long DEAD_THRESHOLD_MS = 6_000L; // silence → DEAD

// private static final Logger log =
// Logger.getLogger(Coordinator.class.getName());

// // ── State ─────────────────────────────────────────────────

// /**
// * Primary worker registry.
// * Key = WorkerId
// * Value = last-seen timestamp (epoch ms) — updated on every HEARTBEAT.
// *
// * A second map holds the full {@link WorkerInfo} for socket / status access.
// */
// private final ConcurrentHashMap<WorkerId, Long> lastSeen = new
// ConcurrentHashMap<>();
// private final ConcurrentHashMap<WorkerId, WorkerInfo> workers = new
// ConcurrentHashMap<>();

// /**
// * Re-queue placeholder — in Phase 2 this will be a real task queue.
// * For Phase 1 we just log which worker IDs need their tasks re-scheduled.
// */
// private final BlockingQueue<WorkerId> reQueuedWorkers = new
// LinkedBlockingQueue<>();

// private final ScheduledExecutorService scheduler =
// Executors.newSingleThreadScheduledExecutor(r -> {
// Thread t = new Thread(r, "heartbeat-monitor");
// t.setDaemon(true);
// return t;
// });

// private final ExecutorService workerHandlers =
// Executors.newCachedThreadPool(r -> {
// Thread t = new Thread(r);
// t.setDaemon(true);
// return t;
// });

// private volatile boolean running = true;

// // ── Entry-point ───────────────────────────────────────────

// public static void main(String[] args) throws IOException {
// new Coordinator().start();
// }

// public void start() throws IOException {
// scheduler.scheduleAtFixedRate(
// this::heartbeatCheck,
// TICK_INTERVAL_MS,
// TICK_INTERVAL_MS,
// TimeUnit.MILLISECONDS);

// log.info("Coordinator listening on port " + COORDINATOR_PORT);

// try (ServerSocket serverSocket = new ServerSocket(COORDINATOR_PORT)) {
// while (running) {
// Socket client = serverSocket.accept(); // blocks until a worker connects
// workerHandlers.submit(() -> handleWorkerConnection(client));
// }
// }
// }

// // ── Worker connection handler ─────────────────────────────

// private void handleWorkerConnection(Socket socket) {
// String remote = socket.getRemoteSocketAddress().toString();
// log.info("New connection from " + remote);
// WorkerInfo info = null;

// try {
// InputStream in = socket.getInputStream();
// OutputStream out = socket.getOutputStream();

// // First packet MUST be REGISTER_WORKER
// Packet first = PacketCodec.read(in);
// if (first.getType() != PacketType.REGISTER_WORKER) {
// log.warning("Expected REGISTER_WORKER from " + remote
// + " but got " + PacketType.name(first.getType()));
// socket.close();
// return;
// }
// info = registerWorker(first, socket, out);

// // Dispatch all subsequent packets from this worker
// while (running && !socket.isClosed()) {
// Packet pkt = PacketCodec.read(in);
// dispatch(pkt, info);
// }

// } catch (EOFException | SocketException e) {
// // Worker disconnected cleanly or abruptly
// String wid = (info != null) ? info.getId().toString() : remote;
// log.info("Worker " + wid + " disconnected: " + e.getMessage());
// if (info != null)
// handleDisconnect(info);
// } catch (IOException e) {
// log.log(Level.WARNING, "I/O error on connection " + remote, e);
// if (info != null)
// handleDisconnect(info);
// }
// }

// // ── REGISTER_WORKER ───────────────────────────────────────

// /**
// * Extracts worker metadata from the registration packet, stores it in both
// * registry maps, and sends back an {@code ACK_REGISTER}.
// */
// private WorkerInfo registerWorker(Packet pkt, Socket socket, OutputStream
// out)
// throws IOException {

// String rawId = pkt.get("workerId");
// String host = pkt.get("host", socket.getInetAddress().getHostAddress());
// int port = Integer.parseInt(pkt.get("port", "0"));

// WorkerId id = (rawId != null) ? WorkerId.of(rawId) : WorkerId.generate();
// WorkerInfo info = new WorkerInfo(id, host, port, socket, out);

// workers.put(id, info);
// lastSeen.put(id, System.currentTimeMillis());

// log.info("Registered worker: " + info);

// // Acknowledge
// Map<String, String> ackPayload = Map.of(
// "workerId", id.toString(),
// "status", "OK");
// PacketCodec.write(out, new Packet(PacketType.ACK_REGISTER, ackPayload));

// return info;
// }

// // ── Packet dispatcher ─────────────────────────────────────

// private void dispatch(Packet pkt, WorkerInfo info) {
// switch (pkt.getType()) {
// case PacketType.HEARTBEAT -> handleHeartbeat(info);
// case PacketType.TASK_COMPLETE -> handleTaskComplete(pkt, info);
// case PacketType.TASK_FAILED -> handleTaskFailed(pkt, info);
// default -> log.warning("Unexpected packet " + PacketType.name(pkt.getType())
// + " from worker " + info.getId());
// }
// }

// // ── HEARTBEAT ─────────────────────────────────────────────

// private void handleHeartbeat(WorkerInfo info) {
// long now = System.currentTimeMillis();
// lastSeen.put(info.getId(), now);
// info.touch();
// log.fine("Heartbeat from " + info.getId());
// }

// // ── TASK_COMPLETE / TASK_FAILED ───────────────────────────
// // Stubs – Phase 2 will fill these in.

// private void handleTaskComplete(Packet pkt, WorkerInfo info) {
// log.info("Task complete from " + info.getId()
// + " taskId=" + pkt.get("taskId", "<none>"));
// }

// private void handleTaskFailed(Packet pkt, WorkerInfo info) {
// log.warning("Task failed on " + info.getId()
// + " taskId=" + pkt.get("taskId", "<none>")
// + " reason=" + pkt.get("reason", "<none>"));
// }

// // ── Heartbeat monitor (runs every TICK_INTERVAL_MS) ───────

// /**
// * Scheduled task: iterates every registered worker, compares the current
// * wall-clock time against the last-seen timestamp stored in
// * {@link #lastSeen}, and marks any worker whose silence exceeds
// * {@value #DEAD_THRESHOLD_MS} ms as {@link WorkerStatus#DEAD}.
// */
// private void heartbeatCheck() {
// long now = System.currentTimeMillis();

// for (Map.Entry<WorkerId, Long> entry : lastSeen.entrySet()) {
// WorkerId id = entry.getKey();
// long silence = now - entry.getValue();

// if (silence > DEAD_THRESHOLD_MS) {
// WorkerInfo info = workers.get(id);
// if (info != null && info.markDead()) {
// log.warning(String.format(
// "Worker %s declared DEAD (silent for %d ms). Re-queuing tasks.",
// id, silence));
// reQueuedWorkers.offer(id);
// cleanupWorker(id, info);
// }
// }
// }
// }

// // ── Cleanup helpers ───────────────────────────────────────

// private void handleDisconnect(WorkerInfo info) {
// if (info.markDead()) {
// log.info("Marking worker " + info.getId() + " DEAD due to disconnect.");
// reQueuedWorkers.offer(info.getId());
// }
// cleanupWorker(info.getId(), info);
// }

// private void cleanupWorker(WorkerId id, WorkerInfo info) {
// lastSeen.remove(id);
// workers.remove(id);
// try {
// info.getSocket().close();
// } catch (IOException ignored) {
// }
// log.info("Cleaned up worker " + id
// + ". Total live workers: " + workers.size());
// }

// // ── Public accessors (useful for tests) ───────────────────

// public int getLiveWorkerCount() {
// return workers.size();
// }

// public ConcurrentHashMap<WorkerId, WorkerInfo> getWorkers() {
// return workers;
// }

// public BlockingQueue<WorkerId> getReQueuedWorkers() {
// return reQueuedWorkers;
// }
// }