package com.mapreduce.common;

import java.util.concurrent.atomic.AtomicReference;

public class TaskRecord {
    private static final int maxAttempts = 3;
    private final MapTask task;
    private final AtomicReference<TaskStatus> status = new AtomicReference<>(TaskStatus.PENDING);
    private volatile WorkerId assignedWorker = null;
    private volatile int attempts = 0;

    public TaskRecord(MapTask task) {
        this.task = task;
    }

    public MapTask getTask() {
        return task;
    }

    public TaskStatus getStatus() {
        return status.get();
    }

    public WorkerId getAssignedWorker() {
        return assignedWorker;
    }

    public int getAttempts() {
        return attempts;
    }

    public boolean hasExceededRetries() {
        return attempts >= maxAttempts;
    }

    public void assign(WorkerId worker) {
        assignedWorker = worker;
        attempts++;
        status.set(TaskStatus.IN_PROGRESS);
    }

    public boolean comlpete() {
        return status.compareAndSet(TaskStatus.IN_PROGRESS, TaskStatus.COMPLETED);
    }

    public boolean fail() {
        assignedWorker = null;
        return status.compareAndSet(TaskStatus.IN_PROGRESS, TaskStatus.FAILED);
    }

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
