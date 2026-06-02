package com.mapreduce.master;

import java.util.logging.Level;
import java.util.logging.Logger;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.util.concurrent.*;
import java.util.List;
import java.util.Map;

import com.mapreduce.common.*;

public class Master {
    public static final int MasterPort = 9090;
    private static Logger log = Logger.getLogger(Master.class.getName());

    private final ConcurrentHashMap<WorkerId, Long> lastseen = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<WorkerId, WorkerInfo> workers = new ConcurrentHashMap<>();

    private final BlockingQueue<WorkerId> reQueueWorkers = new LinkedBlockingQueue<>();
    private final ExecutorService workerHandlers = Executors.newCachedThreadPool(
            r -> {
                Thread t = new Thread(r);
                t.setDaemon(true);
                return t;
            });
    private volatile boolean running = true;

    public void start() throws IOException {
        try (ServerSocket serverSocket = new ServerSocket(MasterPort)) {
            while (running) {
                Socket client = serverSocket.accept();
                workerHandlers.submit(() -> handleWorkerConnection(client));
            }
        }
    }

    private void handleWorkerConnection(Socket socket) {
        String remote = socket.getRemoteSocketAddress().toString();
        log.info("New Connection from " + remote);
        WorkerInfo info = null;
        try {
            InputStream in = socket.getInputStream();
            OutputStream out = socket.getOutputStream();

            Packet first = PacketCodec.read(in);
            if (first.getType() != PacketType.REGISTER_WORKER) {
                log.warning("Expected Register worker from " + remote);
                socket.close();
                return;
            }
            info = registerWorker(first, socket, out);
        } catch (EOFException | SocketException e) {
            String wid = (info != null) ? info.getId().toString() : remote;
            log.info("Worker " + wid + " disconnected: " + e.getMessage());
            if (info != null)
                handleDisconnect(info);
        } catch (IOException e) {
            log.log(Level.WARNING, "I/O error on connection " + remote, e);
            if (info != null)
                handleDisconnect(info);
        }

    }

    private WorkerInfo registerWorker(Packet pkt, Socket socket, OutputStream out) throws IOException {
        String rawId = pkt.get("workerId");
        String host = pkt.get("host", socket.getInetAddress().getHostAddress());
        int port = Integer.parseInt(pkt.get("port", "0"));
        WorkerId id = (rawId != null) ? WorkerId.of(rawId) : WorkerId.generate();
        WorkerInfo info = new WorkerInfo(id, host, port, socket, out);
        workers.put(id, info);
        lastseen.put(id, System.currentTimeMillis());
        log.info("Registered worker: " + info);
        Map<String, String> ackPayload = Map.of("workerId", id.toString(), "status", "OK");
        PacketCodec.write(out, new Packet(PacketType.ACK_REGISTER, ackPayload));
        return info;
    }

    private void handleDisconnect(WorkerInfo info) {
        if (info.markDead()) {
            log.info("Marking worker " + info.getId() + " Dead dur to disconnect");
            reQueueWorkers.offer(info.getId());
        }
        cleanupWorker(info.getId(), info);
    }

    private void cleanupWorker(WorkerId id, WorkerInfo info) {
        lastseen.remove(id);
        workers.remove(id);
        try {
            info.getSocket().close();
        } catch (IOException ignored) {
        }
        log.info("Cleaned up worker " + id
                + ". Total live workers: " + workers.size());
    }

    public void loadSplits(String inputfile, String mapperClass, long splitBytes, int numReducers,
            String intermediateDir) throws IOException {
        InputSplitter splitter = new InputSplitter(splitBytes, mapperClass, numReducers, intermediateDir);
        List<MapTask> tasks = splitter.split(inputfile);

    }

    public static void main(String args[]) throws IOException {
        // new Master().start();
        String inputfile = args[0];
        String mapperClass = args[1];
        long splitBytes = args.length > 2 ? Long.parseLong(args[2]) * 1024 * 1024 : InputSplitter.defaultSplit;
        int numReducers = args.length > 3 ? Integer.parseInt(args[3]) : 3;
        String intermediateDir = args.length > 4 ? args[4] : System.getProperty("java.io.tmpdir") + "/mapreduce";
        Master master = new Master();
        master.loadSplits(inputfile, mapperClass, splitBytes, numReducers, intermediateDir);
        master.start();
    }

}
