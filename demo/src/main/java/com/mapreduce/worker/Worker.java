package com.mapreduce.worker;

import java.net.Socket;
import java.net.SocketException;
import java.util.Map;
import java.util.logging.*;
import java.io.*;

import com.mapreduce.common.Packet;
import com.mapreduce.common.PacketCodec;
import com.mapreduce.common.PacketType;
import com.mapreduce.common.WorkerId;

public class Worker {
    private final String MasterHost;
    private final int MasterPort;
    private final WorkerId id;

    private static final int RETRY_LIMIT = 5;
    private Socket socket;
    private OutputStream out;
    private InputStream in;
    private volatile boolean running = true;

    private static final Logger log = Logger.getLogger(Worker.class.getName());

    public Worker(String host, int port) {
        this.MasterHost = host;
        this.MasterPort = port;
        this.id = WorkerId.generate();

    }

    private void connect() throws Exception {
        IOException lastEx = null;
        for (int attempt = 1; attempt <= RETRY_LIMIT; attempt++) {
            try {
                log.info(String.format("Connecting to Master %s:%d {attempt %d/%d}", MasterHost, MasterPort, attempt,
                        RETRY_LIMIT));
                socket = new Socket(MasterHost, MasterPort);
                out = new BufferedOutputStream(socket.getOutputStream());
                in = new BufferedInputStream(socket.getInputStream());
                log.info("Connected");
                return;
            } catch (IOException e) {
                lastEx = e;
                log.warning("Failed" + e.getMessage());
            }
        }
        throw new IOException("Fail");
    }

    private void register() throws IOException {
        Map<String, String> payload = Map.of(
                "workerId", id.toString(),
                "host", socket.getLocalAddress().getHostAddress(),
                "port", String.valueOf(socket.getLocalPort()));
        Packet reg = new Packet(PacketType.REGISTER_WORKER, payload);
        log.info("Sending REGISTER_WORKER: " + id);
        PacketCodec.write(out, reg);
        Packet ack = PacketCodec.read(in);

        // Packet ack = PacketCodec.read(in);
        if (ack.getType() != PacketType.ACK_REGISTER) {
            throw new IOException("Expected ACK_REGISTER, got "
                    + PacketType.name(ack.getType()));
        }
        log.info("Registration acknowledged by master. Assigned id: "
                + ack.get("workerId"));
    }

    private void listen() {
        log.info("Worker " + id + " waiting for task");
        try {
            while (running && !socket.isClosed()) {
                Packet pkt = PacketCodec.read(in);
                dispatchInbound(pkt);
            }

        } catch (EOFException | SocketException e) {
            log.info("Master closed connection: " + e.getMessage());
        } catch (IOException e) {
            if (running)
                log.log(Level.WARNING, "Inbound read error", e);
        } finally {
            shutdown();
        }
    }

    private void dispatchInbound(Packet pkt) {
        switch (pkt.getType()) {
            case PacketType.ASSIGN_TASK:
                handleAssignTask(pkt);
                break;
            case PacketType.SHUTDOWN:
                shutdown();

        }
    }

    private void handleAssignTask(Packet pkt) {
        // Phase 2: deserialize task, run map/reduce logic, send TASK_COMPLETE.
        log.info("Received ASSIGN_TASK: taskId=" + pkt.get("taskId", "<none>")
                + " type=" + pkt.get("taskType", "<none>"));
    }

    private synchronized void shutdown() {
        if (!running)
            return;
        running = false;
        log.info("Shutting down worker " + id + " – reason: ");
        // heartbeatExecutor.shutdownNow();
        try {
            socket.close();
        } catch (IOException ignored) {
        }
    }

    public static void main(String args[]) throws Exception {
        String host;
        int port;
        if (args.length > 0)
            host = args[0];
        else
            host = "localhost";

        if (args.length > 1) {
            port = Integer.parseInt(args[1]);
        } else {
            port = 9090;
        }
        new Worker(host, port).start();
    }

    public void start() throws Exception {
        connect();
        register();
        listen();
    }
}
