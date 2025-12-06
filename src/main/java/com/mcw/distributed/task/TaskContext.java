package com.mcw.distributed.task;

import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

public class TaskContext {

    private final Map<String, Object> results = new ConcurrentHashMap<>();

    private final Map<String, Object> attributes = new ConcurrentHashMap<>();

    private final Map<String, CompletableFuture<?>> futures = new ConcurrentHashMap<>();

    private final String requestId;

    private final long startTime;

    public long getDefaultTimeout() {
        return 30000L;
    }

    public TaskContext(String requestId) {
        this.requestId = requestId;
        this.startTime = System.currentTimeMillis();
    }

    @SuppressWarnings("unchecked")
    public <T> T getResult(String taskName) {
        CompletableFuture<T> future = (CompletableFuture<T>) futures.get(taskName);
        if (future != null && future.isDone()) {
            try {
                return future.get();
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }
        return (T) results.get(taskName);
    }

    public <T> void putResult(String taskName, T result) {
        results.put(taskName, result);
    }

    public <T> void putFuture(String taskName, CompletableFuture<T> future) {
        futures.put(taskName, future);
    }

    public void removeFuture(String taskName) {
        futures.remove(taskName);
    }

    @SuppressWarnings("unchecked")
    public <T> T getAttribute(String key) {
        return (T) attributes.get(key);
    }

    public void putAttribute(String key, Object value) {
        attributes.put(key, value);
    }

    public <T> T getInput() {
        return this.getAttribute("input");
    }

    public boolean isDependencyCompleted(String taskName) {
        return results.containsKey(taskName) ||
                (futures.containsKey(taskName) && futures.get(taskName).isDone());
    }

    @SuppressWarnings("unchecked")
    public <T> CompletableFuture<T> getFuture(String taskName) {
        return (CompletableFuture<T>) futures.get(taskName);
    }

    public Map<String, Object> getResults() {
        return results;
    }

    public Map<String, Object> getAttributes() {
        return attributes;
    }

    public Map<String, CompletableFuture<?>> getFutures() {
        return futures;
    }

    public String getRequestId() {
        return requestId;
    }

    public long getStartTime() {
        return startTime;
    }
}
