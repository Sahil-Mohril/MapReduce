package com.mapreduce.master;

import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.logging.Logger;

import com.mapreduce.common.MapTask;
import com.mapreduce.common.TaskRecord;
import com.mapreduce.common.WorkerId;

public class TaskQueue {
    private static final Logger log = Logger.getLogger(TaskQueue.class.getName());
    private final BlockingQueue<TaskRecord> pendingQueue = new LinkedBlockingQueue<>();
    private final ConcurrentHashMap<String, TaskRecord> allTasks = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<WorkerId, TaskRecord> workerTask = new ConcurrentHashMap<>();

    public void enqueueAll(List<MapTask> tasks) {
        for (MapTask t : tasks) {
            TaskRecord rec = new TaskRecord(t);
            allTasks.put(t.getTaskId().toString(), rec);
            pendingQueue.offer(rec);
        }
        log.info("Enqueued " + tasks.size() + " map tasks. Total pending: " + pendingQueue.size());
    }

    public MapTask assignNext(WorkerId workerId) {
        TaskRecord rec = pendingQueue.poll();
        if (rec == null)
            return null;
        rec.assign(workerId);
        workerTask.put(workerId, rec);
        log.info("Assigned " + rec.getTask() + " to woker " + workerId);
        return rec.getTask();
    }

}
