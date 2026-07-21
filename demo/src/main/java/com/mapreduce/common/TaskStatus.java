package com.mapreduce.common;

/**
 * Life-cycle states a {@link MapTask} can be in, as tracked by the Coordinator.
 */
public enum TaskStatus {
    /** Waiting in the queue to be assigned to a worker. */
    PENDING,
    /** Assigned to a worker and currently executing. */
    IN_PROGRESS,
    /** Worker reported successful completion. */
    COMPLETED,
    /** Worker reported failure or the assigned worker died – will be re-queued. */
    FAILED
}
