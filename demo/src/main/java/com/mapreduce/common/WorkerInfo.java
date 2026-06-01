package com.mapreduce.common;

import java.io.OutputStream;
import java.net.Socket;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

public final class WorkerInfo {

    private final WorkerId id;
    private final String host;
    private final int port;
    private Socket socket;
    private OutputStream out;
    private AtomicLong lastSeen;
    private final AtomicReference<WorkerStatus> status;

    public WorkerInfo(WorkerId id, String host, int port, Socket socket, OutputStream out) {
        this.id = id;
        this.host = host;
        this.port = port;
        this.socket = socket;
        this.out = out;
        this.lastSeen = new AtomicLong(System.currentTimeMillis());
        this.status = new AtomicReference<>(WorkerStatus.ALIVE);
    }

    public WorkerId getId() {
        return id;
    }

    public String getHost() {
        return host;
    }

    public int getPort() {
        return port;
    }

    public Socket getSocket() {
        return socket;
    }

    public OutputStream getOut() {
        return out;
    }

    public long getLastSeenMs() {
        return lastSeen.get();
    }

    public WorkerStatus getStatus() {
        return status.get();
    }

    public void touch() {
        lastSeen.set(System.currentTimeMillis());
        status.set(WorkerStatus.ALIVE);
    }

    public boolean markDead() {
        return status.compareAndSet(WorkerStatus.ALIVE, WorkerStatus.DEAD);
    }

    public boolean isAlive() {
        return status.get() == WorkerStatus.ALIVE;
    }

    @Override
    public String toString() {
        return String.format("WorkerInfo{id=%s, host=%s, port=%d, status=%s, lastSeen=%dms ago}",
                id, host, port, status.get(),
                System.currentTimeMillis() - lastSeen.get());
    }
}