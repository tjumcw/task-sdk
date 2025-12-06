package com.mcw.distributed.task;

import java.util.*;
import java.util.function.Function;
import java.util.stream.Collectors;

public class TaskDag {

    private final Map<String, Set<String>> graph = new HashMap<>();

    private final Set<String> nodes = new HashSet<>();

    private Map<String, TaskNode> taskNodeMap = new HashMap<>();

    public void addNode(String node) {
        nodes.add(node);
        graph.putIfAbsent(node, new HashSet<>());
    }

    public void addEdge(String from, String to) {
       graph.computeIfAbsent(from, k -> new HashSet<>()).add(to);
       nodes.add(from);
       nodes.add(to);
    }

    public boolean hasCycle() {
        Set<String> visited = new HashSet<>();
        Set<String> recursionStack = new HashSet<>();

        for (String node : nodes) {
            if (checkHasCycle(node, visited, recursionStack)) {
                return true;
            }
        }
        return false;
    }

    private boolean checkHasCycle(String node, Set<String> visited, Set<String> recursionStack) {
        if (recursionStack.contains(node)) {
            return true;
        }
        if (visited.contains(node)) {
            return false;
        }
        visited.add(node);
        recursionStack.add(node);

        // 递归检查所有邻居节点
        for (String neighbor : graph.getOrDefault(node, Collections.emptySet())) {
            if (checkHasCycle(neighbor, visited, recursionStack)) {
                return true;
            }
        }

        recursionStack.remove(node);
        return false;
    }

    public List<String> topologicalSort() {
        Map<String, Integer> inDegree = new HashMap<>();
        Queue<String> queue = new LinkedList<>();
        List<String> result = new ArrayList<>();

        // 初始化入度
        nodes.forEach(node -> inDegree.put(node, 0));
        graph.values().forEach(neighbors ->
                neighbors.forEach(neighbor ->
                        inDegree.put(neighbor, inDegree.get(neighbor) + 1)));

        // 找到入度为0的节点
        inDegree.entrySet().stream()
                .filter(entry -> entry.getValue() == 0)
                .map(Map.Entry::getKey)
                .forEach(queue::offer);

        // 拓扑排序
        while (!queue.isEmpty()) {
            String current = queue.poll();
            result.add(current);

            for (String neighbor : graph.getOrDefault(current, Collections.emptySet())) {
                inDegree.put(neighbor, inDegree.get(neighbor) -1);
                if (inDegree.get(neighbor) == 0) {
                    queue.offer(neighbor);
                }
            }
        }

        if (result.size() != nodes.size()) {
            throw new IllegalStateException("有环依赖");
        }

        return result;
    }

    public TaskNode getTaskNode(String taskName) {
        TaskNode taskNode = taskNodeMap.get(taskName);
        if (Objects.isNull(taskNode)) {
            throw new IllegalArgumentException("任务不存在：" + taskName);
        }
        return taskNode;
    }

    public List<TaskNode> getTaskNodes() {
        return new ArrayList<>(this.taskNodeMap.values());
    }


    public void initTaskNodes(List<TaskNode> taskNodes) {
        this.taskNodeMap = Optional.ofNullable(taskNodes).orElseGet(ArrayList::new).stream().collect(Collectors.toMap(
                node -> node.getAction().getName(),
                Function.identity(),
                (existing, replacing) -> existing,
                HashMap::new
        ));
    }
}
