package com.mcw.distributed.task;

import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;

public class TaskNode {

    private final TaskAction<?> action;

    private final Set<String> dependencies = new HashSet<>();

    private final boolean async;

    private final int retryCount;

    private String description;

    public TaskNode(TaskAction<?> action, boolean async, int retryCount) {
        this.action = action;
        this.async = async;
        this.retryCount = retryCount;
    }

    public TaskNode dependsOn(String... taskNames) {
        this.dependencies.addAll(Arrays.asList(taskNames));
        return this;
    }

    public TaskAction<?> getAction() {
        return action;
    }

    public Set<String> getDependencies() {
        return dependencies;
    }

    public boolean isAsync() {
        return async;
    }

    public int getRetryCount() {
        return retryCount;
    }

    public String getDescription() {
        return description;
    }

    public void setDescription(String description) {
        this.description = description;
    }
}
