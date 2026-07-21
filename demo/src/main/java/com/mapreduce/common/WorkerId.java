package com.mapreduce.common;

import java.util.Objects;
import java.util.UUID;

/**
 * Strongly-typed identifier for a worker process.
 * Wraps a UUID so that it can be used as a {@link java.util.concurrent.ConcurrentHashMap} key.
 */
public final class WorkerId {

    private final String id;

    public WorkerId(String id) {
        this.id = Objects.requireNonNull(id, "id must not be null");
    }

    /** Factory – generates a fresh random ID. */
    public static WorkerId generate() {
        return new WorkerId(UUID.randomUUID().toString());
    }

    /** Factory – reconstitutes from a wire string. */
    public static WorkerId of(String id) {
        return new WorkerId(id);
    }

    public String toString() { return id; }

    @Override public boolean equals(Object o) {
        return o instanceof WorkerId w && id.equals(w.id);
    }

    @Override public int hashCode() { return id.hashCode(); }
}
