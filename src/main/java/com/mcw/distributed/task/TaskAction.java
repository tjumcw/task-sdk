package com.mcw.distributed.task;

public interface TaskAction<R> {

    String getName();

    R execute(TaskContext context);

    default boolean supportSync() {
        return true;
    }

    default long timeout() {
        return 5000L;
    }

    default void onError(TaskContext context, Throwable throwable) {
        throw new RuntimeException("task execution failed: " + getName(), throwable);
    }
}
