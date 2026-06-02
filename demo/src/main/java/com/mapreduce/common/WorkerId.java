package com.mapreduce.common;

import java.util.Objects;
import java.util.UUID;

public class WorkerId {
    private final String id;

    public WorkerId(String id) {
        this.id = Objects.requireNonNull(id, "id must not be null");
    }

    public static WorkerId generate() {
        return new WorkerId(UUID.randomUUID().toString());
    }

    public static WorkerId of(String id) {
        return new WorkerId(id);
    }

    public String toString() {
        return (id);
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof WorkerId))
            return false;

        WorkerId w = (WorkerId) o;
        return id.equals(w.id);
    }

    @Override
    public int hashCode() {
        return id.hashCode();
    }

}
