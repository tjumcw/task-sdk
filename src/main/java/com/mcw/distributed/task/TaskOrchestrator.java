package com.mcw.distributed.task;

import java.util.*;
import java.util.concurrent.*;
import java.util.stream.Collectors;

public class TaskOrchestrator {

    private final Executor taskExecutor = Executors.newVirtualThreadPerTaskExecutor();

    private final Map<String, TaskDag> flowRegistry = new ConcurrentHashMap<>();

    public void registerFlow(String flowName, List<TaskNode> taskNodes) {
        // 验证流程
        TaskDag taskDag = this.validateThenBuildFlow(taskNodes);
        taskDag.initTaskNodes(taskNodes);
        flowRegistry.put(flowName, taskDag);
    }

    public  <T> T execute(TaskDag dag, Object input) {
        TaskContext context = this.buildTaskContext(input);

        // 拓扑排序，按顺序执行任务
        List<String> executionOrder = dag.topologicalSort();
        for (String taskName : executionOrder) {
            TaskNode taskNode = dag.getTaskNode(taskName);
            this.executeTaskNode(taskNode, context);
        }

        // 等待所有异步任务完成
        this.waitForCompletion(dag.getTaskNodes(), context);

        return context.getResult(executionOrder.getLast());

    }

    private TaskDag validateThenBuildFlow(List<TaskNode> taskNodes) {
        Set<String> taskNodeNames = new HashSet<>();
        for (TaskNode taskNode : taskNodes) {
            String taskNodeName = taskNode.getAction().getName();
            if (!taskNodeNames.add(taskNodeName)) {
                throw new IllegalArgumentException("任务节点名称重复：" + taskNodeName);
            }
        }

        // 检查依赖是否存在
        for (TaskNode taskNode : taskNodes) {
            for (String dependency : taskNode.getDependencies()) {
                if (!taskNodeNames.contains(dependency)) {
                    throw new IllegalArgumentException("依赖任务不存在：" + dependency);
                }
            }
        }

        // 构建dag验证无环
        TaskDag taskDag = this.buildDag(taskNodes);
        if (taskDag.hasCycle()) {
            throw new IllegalArgumentException("任务有环依赖");
        }

        return taskDag;
    }

    private TaskDag buildDag(List<TaskNode> taskNodes) {
        TaskDag taskDag = new TaskDag();
        for (TaskNode taskNode : taskNodes) {
            taskDag.addNode(taskNode.getAction().getName());
            for (String dependency : taskNode.getDependencies()) {
                taskDag.addEdge(dependency, taskNode.getAction().getName());
            }
        }
        return taskDag;
    }

    private TaskContext buildTaskContext(Object input) {
        String requestId = UUID.randomUUID().toString().replace("-", "");
        TaskContext context = new TaskContext(requestId);
        context.putAttribute("input", input);
        return context;
    }

    private void executeTaskNode(TaskNode taskNode, TaskContext context) {
        // 等待所有依赖任务完成
        this.waitForDependencies(context, taskNode.getDependencies());

        if (taskNode.isAsync() && taskNode.getAction().supportSync()) {
            // 异步执行
            CompletableFuture<Object> future = CompletableFuture
                    .supplyAsync(() -> this.executeWithRetry(taskNode, context), taskExecutor)
                    .orTimeout(taskNode.getAction().timeout(), TimeUnit.MILLISECONDS);

            context.putFuture(taskNode.getAction().getName(), future);
        } else {
            // 同步执行
            Object result = this.executeWithRetry(taskNode, context);
            context.putResult(taskNode.getAction().getName(), result);
        }
    }



    private void waitForDependencies(TaskContext context, Set<String> dependencies) {
        if (dependencies.isEmpty()) {
            return;
        }

        List<CompletableFuture<?>> dependencyFutures = new ArrayList<>();

        for (String dependency : dependencies) {
            // 检查依赖任务是否已完成（同步任务）
            if (context.getResult(dependency) != null) {
                continue;
            }

            // 检查依赖任务是否有异步任务（批量添加，一次完成）
            CompletableFuture<?> future = context.getFuture(dependency);
            if (future != null) {
                dependencyFutures.add(future);
            } else {
                // 既没有结果也没有future，说明依赖任务还没有执行（这不应该发生，拓扑排序保证了执行顺序）
                throw new IllegalStateException("依赖任务未完成：" + dependency);
            }
        }

        // 等待所有异步依赖任务完成
        if (!dependencies.isEmpty()) {
            try {
                CompletableFuture<Void> allDependencies = CompletableFuture.allOf(
                        dependencyFutures.toArray(new CompletableFuture[0])
                );

                allDependencies.get(context.getDefaultTimeout(), TimeUnit.SECONDS);

                // 将异步依赖任务的结果转移到结果集中
                for (String dependency : dependencies) {
                    CompletableFuture<Object> future = context.getFuture(dependency);
                    if (future != null && future.isDone() && !future.isCompletedExceptionally()) {
                        try {
                            Object result = future.get();
                            context.putResult(dependency, result);
                            context.removeFuture(dependency);
                        } catch (Exception e) {
                            throw new RuntimeException("获取依赖任务结果失败", e);
                        }
                    }
                }
            } catch (TimeoutException e) {
                throw new RuntimeException("依赖任务执行超时", e);
            } catch (Exception e) {
                throw new RuntimeException("依赖任务执行失败", e);
            }

        }
    }

    private Object executeWithRetry(TaskNode taskNode, TaskContext context) {
        int retryCount = taskNode.getRetryCount();
        Throwable lastException = null;

        for (int i = 0; i <= retryCount; i++) {
            try {
                return taskNode.getAction().execute(context);
            } catch (Exception e) {
                lastException = e;
                if (i < retryCount) {
                    try {
                        Thread.sleep(100L * (i + 1));
                    } catch (InterruptedException ignored) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
            }
        }

        taskNode.getAction().onError(context, lastException);
        throw new RuntimeException("冲时候任务依旧执行失败：" + taskNode.getAction().getName(), lastException);
    }

    private void waitForCompletion(List<TaskNode> taskNodes, TaskContext context) {
        Map<String ,CompletableFuture<?>> asyncActionMap = taskNodes.stream()
                .filter(TaskNode::isAsync)
                .map(TaskNode::getAction)
                .filter(Objects::nonNull)
                .map(action -> new AbstractMap.SimpleEntry<>(action.getName(), context.getFuture(action.getName())))
                .filter(entry -> entry.getKey() != null && entry.getValue() != null)
                .collect(Collectors.toMap(
                        AbstractMap.SimpleEntry::getKey,
                        AbstractMap.SimpleEntry::getValue,
                        (existing, replacing) -> existing,
                        HashMap::new
                ));

        if (!asyncActionMap.isEmpty()) {
            try {
                CompletableFuture.allOf(asyncActionMap.values().toArray(new CompletableFuture[0]))
                        .get(context.getDefaultTimeout(), TimeUnit.SECONDS);
                for (Map.Entry<String, CompletableFuture<?>> entry : asyncActionMap.entrySet()) {
                    String name = entry.getKey();
                    CompletableFuture<?> future = entry.getValue();
                    if (name == null || future == null) {
                        continue;
                    }
                    if (future.isDone() && !future.isCompletedExceptionally()) {
                        try {
                            Object result = future.get();
                            context.putResult(name, result);
                            context.removeFuture(name);
                        } catch (Exception e) {
                            throw new RuntimeException("获取异步任务结果失败：" + name, e);
                        }
                    }
                }
            } catch (Exception e) {
                throw new RuntimeException("任务执行失败", e);
            }
        }
    }
}
