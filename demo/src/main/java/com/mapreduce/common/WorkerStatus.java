package com.mapreduce.common;

/**
 * Life-cycle states a worker can be in, as tracked by the Coordinator.
 */
public enum WorkerStatus {
    /** Connected and recently heartbeated. */
    ALIVE,
    /** No heartbeat received within the deadline – tasks will be re-queued. */
    DEAD
}
