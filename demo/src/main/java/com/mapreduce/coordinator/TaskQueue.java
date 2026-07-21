package com.mapreduce.coordinator;

import com.mapreduce.common.*;

import java.util.Collection;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.logging.Logger;
import java.util.stream.Collectors;

/**
 * Thread-safe task registry for the Coordinator.
 *
 * <p>Maintains three logical collections:
 * <ul>
 *   <li><b>pending queue</b>  – tasks waiting to be assigned ({@link BlockingQueue})</li>
 *   <li><b>all-tasks map</b>  – fast lookup by taskId for status updates</li>
 *   <li><b>worker→task map</b> – used by the heartbeat monitor to re-queue tasks
 *       when a worker dies</li>
 * </ul>
 */
public final class TaskQueue {

    private static final Logger log = Logger.getLogger(TaskQueue.class.getName());

    /** Tasks waiting to be dispatched to a worker. */
    private final BlockingQueue<TaskRecord> pendingQueue = new LinkedBlockingQueue<>();

    /** All tasks, indexed by taskId, for O(1) status updates. */
    private final ConcurrentHashMap<String, TaskRecord> allTasks = new ConcurrentHashMap<>();

    /** Maps workerId → the single task currently running on that worker. */
    private final ConcurrentHashMap<WorkerId, TaskRecord> workerTask = new ConcurrentHashMap<>();

    // ── Ingestion ─────────────────────────────────────────────

    /**
     * Adds a batch of tasks (from the splitter) to the queue.
     * All tasks start in {@link TaskStatus#PENDING}.
     */
    public void enqueueAll(Collection<MapTask> tasks) {
        for (MapTask t : tasks) {
            TaskRecord rec = new TaskRecord(t);
            allTasks.put(t.getTaskId(), rec);
            pendingQueue.offer(rec);
        }
        log.info("Enqueued " + tasks.size() + " map tasks. Total pending: " + pendingQueue.size());
    }

    // ── Assignment ────────────────────────────────────────────

    /**
     * Assigns the next pending task to {@code workerId}.
     *
     * <p>Returns {@code null} if no tasks are waiting (non-blocking poll).
     */
    public MapTask assignNext(WorkerId workerId) {
        TaskRecord rec = pendingQueue.poll();   // non-blocking
        if (rec == null) return null;

        rec.assign(workerId);
        workerTask.put(workerId, rec);
        log.info("Assigned " + rec.getTask().getTaskId() + " → worker " + workerId);
        return rec.getTask();
    }

    // ── Completion / failure ──────────────────────────────────

    /**
     * Marks a task as successfully completed by {@code workerId}.
     */
    public void markComplete(String taskId, WorkerId workerId) {
        TaskRecord rec = allTasks.get(taskId);
        if (rec == null) { log.warning("Unknown taskId: " + taskId); return; }
        if (rec.complete()) {
            workerTask.remove(workerId);
            log.info("Task COMPLETED: " + taskId + " by worker " + workerId);
        }
    }

    /**
     * Marks a task as failed and re-enqueues it unless the retry limit has been
     * exceeded, in which case it is permanently marked {@link TaskStatus#FAILED}.
     */
    public void markFailed(String taskId, WorkerId workerId, String reason) {
        TaskRecord rec = allTasks.get(taskId);
        if (rec == null) { log.warning("Unknown taskId: " + taskId); return; }

        rec.fail();
        workerTask.remove(workerId);

        if (rec.hasExceededRetries()) {
            log.severe("Task " + taskId + " has exceeded max retries – permanently FAILED. Reason: " + reason);
        } else {
            rec.requeue();
            pendingQueue.offer(rec);
            log.warning("Task " + taskId + " FAILED (reason: " + reason
                    + "). Re-enqueued (attempt " + rec.getAttempts() + ").");
        }
    }

    // ── Dead-worker re-queue (called by heartbeat monitor) ────

    /**
     * Re-queues all tasks assigned to {@code deadWorkerId}.
     * Called by the Coordinator heartbeat monitor when a worker is declared DEAD.
     */
    public void requeueTasksForDeadWorker(WorkerId deadWorkerId) {
        TaskRecord rec = workerTask.remove(deadWorkerId);
        if (rec == null) return;  // worker had no task assigned

        log.warning("Worker " + deadWorkerId + " died – re-queuing task: "
                + rec.getTask().getTaskId());
        rec.fail();

        if (rec.hasExceededRetries()) {
            log.severe("Task " + rec.getTask().getTaskId()
                    + " exceeded retry limit. Giving up.");
        } else {
            rec.requeue();
            pendingQueue.offer(rec);
        }
    }

    // ── Queries ───────────────────────────────────────────────

    public int pendingCount()   { return pendingQueue.size(); }
    public boolean hasPending() { return !pendingQueue.isEmpty(); }

    public long completedCount() {
        return allTasks.values().stream()
                .filter(r -> r.getStatus() == TaskStatus.COMPLETED).count();
    }

    public long failedCount() {
        return allTasks.values().stream()
                .filter(r -> r.getStatus() == TaskStatus.FAILED).count();
    }

    public boolean allComplete() {
        return allTasks.values().stream()
                .allMatch(r -> r.getStatus() == TaskStatus.COMPLETED);
    }

    public List<TaskRecord> getAllTasks() {
        return List.copyOf(allTasks.values());
    }

    /** Summary string for logging. */
    public String statusSummary() {
        long pending   = allTasks.values().stream().filter(r -> r.getStatus() == TaskStatus.PENDING).count();
        long inProg    = allTasks.values().stream().filter(r -> r.getStatus() == TaskStatus.IN_PROGRESS).count();
        long completed = completedCount();
        long failed    = failedCount();
        return String.format("Tasks[total=%d pending=%d inProgress=%d completed=%d failed=%d]",
                allTasks.size(), pending, inProg, completed, failed);
    }
}
