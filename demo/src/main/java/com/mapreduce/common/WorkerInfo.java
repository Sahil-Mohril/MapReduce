package com.mapreduce.common;

import java.io.OutputStream;
import java.net.Socket;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Mutable, thread-safe record the Coordinator keeps for every registered worker.
 *
 * <p>Phase 3 adds {@code peerPort}: each worker also runs a small TCP server
 * (separate from its Coordinator connection) so that other workers can connect
 * directly to fetch intermediate bucket data during the shuffle phase. This
 * peer port is registered alongside the worker and handed out to reduce
 * workers via {@code MAP_WORKERS_LIST}.
 */
public final class WorkerInfo {

    private final WorkerId             id;
    private final String               host;
    private final int                  port;       
    private final Socket               socket;
    private final OutputStream         out;
    private final AtomicLong           lastSeenMs;
    private final AtomicReference<WorkerStatus> status;

    private volatile int peerPort = -1;

    public WorkerInfo(WorkerId id, String host, int port,
                      Socket socket, OutputStream out) {
        this.id         = id;
        this.host       = host;
        this.port       = port;
        this.socket     = socket;
        this.out        = out;
        this.lastSeenMs = new AtomicLong(System.currentTimeMillis());
        this.status     = new AtomicReference<>(WorkerStatus.ALIVE);
    }


    public WorkerId   getId()       { return id; }
    public String     getHost()     { return host; }
    public int        getPort()     { return port; }
    public Socket     getSocket()   { return socket; }
    public OutputStream getOut()    { return out; }

    public long       getLastSeenMs()   { return lastSeenMs.get(); }
    public WorkerStatus getStatus()     { return status.get(); }

    public int  getPeerPort()           { return peerPort; }
    public void setPeerPort(int p)      { this.peerPort = p; }


    public void touch() {
        lastSeenMs.set(System.currentTimeMillis());
        status.set(WorkerStatus.ALIVE);
    }

    public boolean markDead() {
        return status.compareAndSet(WorkerStatus.ALIVE, WorkerStatus.DEAD);
    }

    public boolean isAlive() { return status.get() == WorkerStatus.ALIVE; }

    @Override
    public String toString() {
        return String.format("WorkerInfo{id=%s, host=%s, port=%d, peerPort=%d, status=%s, lastSeen=%dms ago}",
                id, host, port, peerPort, status.get(),
                System.currentTimeMillis() - lastSeenMs.get());
    }
}
