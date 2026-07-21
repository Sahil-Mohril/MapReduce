package com.mapreduce.common;

import java.util.concurrent.atomic.AtomicReference;

/**
 * Thread-safe record the Coordinator keeps for every {@link MapTask}.
 *
 * <p>Stores the task itself plus mutable scheduling metadata: current status,
 * which worker is running it, and how many times it has been attempted (used
 * to detect poison-pill tasks that crash every worker they're sent to).
 */
public final class TaskRecord {

    private static final int MAX_ATTEMPTS = 3;

    private final MapTask task;
    private final AtomicReference<TaskStatus> status =
            new AtomicReference<>(TaskStatus.PENDING);
    private volatile WorkerId assignedWorker = null;
    private volatile int      attempts       = 0;

    public TaskRecord(MapTask task) {
        this.task = task;
    }

    // ── Accessors ─────────────────────────────────────────────

    public MapTask    getTask()           { return task; }
    public TaskStatus getStatus()         { return status.get(); }
    public WorkerId   getAssignedWorker() { return assignedWorker; }
    public int        getAttempts()       { return attempts; }
    public boolean    hasExceededRetries(){ return attempts >= MAX_ATTEMPTS; }

    // ── State transitions ─────────────────────────────────────

    /** Marks the task as assigned to {@code worker}. */
    public void assign(WorkerId worker) {
        assignedWorker = worker;
        attempts++;
        status.set(TaskStatus.IN_PROGRESS);
    }

    /** CAS: IN_PROGRESS → COMPLETED. Returns true if transition happened. */
    public boolean complete() {
        return status.compareAndSet(TaskStatus.IN_PROGRESS, TaskStatus.COMPLETED);
    }

    /** CAS: IN_PROGRESS → FAILED. Returns true if transition happened. */
    public boolean fail() {
        assignedWorker = null;
        return status.compareAndSet(TaskStatus.IN_PROGRESS, TaskStatus.FAILED);
    }

    /** Resets to PENDING so the task can be re-queued. */
    public void requeue() {
        assignedWorker = null;
        status.set(TaskStatus.PENDING);
    }

    @Override
    public String toString() {
        return String.format("TaskRecord{id=%s, status=%s, worker=%s, attempts=%d}",
                task.getTaskId(), status.get(), assignedWorker, attempts);
    }
}
