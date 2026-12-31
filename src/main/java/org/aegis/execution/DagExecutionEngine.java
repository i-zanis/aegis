package org.aegis.execution;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.StructuredTaskScope;
import java.util.function.Consumer;

public class DagExecutionEngine {

    private final Set<Long> processedKeys = ConcurrentHashMap.newKeySet();

    public boolean isProcessed(long idempotencyKey) {
        return processedKeys.contains(idempotencyKey);
    }

    public void markProcessed(long idempotencyKey) {
        processedKeys.add(idempotencyKey);
    }

    public List<List<DagTask>> computeExecutionLayers(List<DagTask> tasks) {
        Map<Long, DagTask> taskMap = new HashMap<>();
        Map<Long, Set<Long>> inDegreeMap = new HashMap<>();
        Map<Long, List<Long>> dependentsMap = new HashMap<>();

        for (DagTask task : tasks) {
            taskMap.put(task.taskId(), task);
            inDegreeMap.put(task.taskId(), new HashSet<>(task.dependencies()));
            dependentsMap.putIfAbsent(task.taskId(), new ArrayList<>());
        }

        for (DagTask task : tasks) {
            for (Long depId : task.dependencies()) {
                if (taskMap.containsKey(depId)) {
                    dependentsMap.get(depId).add(task.taskId());
                } else {
                    inDegreeMap.get(task.taskId()).remove(depId);
                }
            }
        }

        List<List<DagTask>> layers = new ArrayList<>();
        Set<Long> remaining = new HashSet<>(taskMap.keySet());

        while (!remaining.isEmpty()) {
            List<DagTask> currentLayer = new ArrayList<>();
            for (Long taskId : remaining) {
                if (inDegreeMap.get(taskId).isEmpty()) {
                    currentLayer.add(taskMap.get(taskId));
                }
            }

            if (currentLayer.isEmpty()) {
                throw new IllegalStateException("Cyclic dependency detected in DAG");
            }

            for (DagTask task : currentLayer) {
                remaining.remove(task.taskId());
                for (Long dep : dependentsMap.get(task.taskId())) {
                    inDegreeMap.get(dep).remove(task.taskId());
                }
            }
            layers.add(currentLayer);
        }

        return layers;
    }

    public void executeDag(List<DagTask> tasks, Consumer<DagTask> taskExecutor) throws Exception {
        List<DagTask> unexecuted = tasks.stream()
                .filter(t -> !processedKeys.contains(t.idempotencyKey()))
                .toList();

        if (unexecuted.isEmpty()) {
            return;
        }

        List<List<DagTask>> layers = computeExecutionLayers(unexecuted);

        for (List<DagTask> layer : layers) {
            try (var scope = StructuredTaskScope.open(StructuredTaskScope.Joiner.awaitAllSuccessfulOrThrow())) {
                for (DagTask task : layer) {
                    scope.fork(() -> {
                        taskExecutor.accept(task);
                        markProcessed(task.idempotencyKey());
                        return null;
                    });
                }
                scope.join();
            }
        }
    }
}
