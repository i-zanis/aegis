package org.aegis.execution;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class DagExecutionEngineTest {

    @Test
    void testTopologicalExecutionWithStructuredConcurrency() throws Exception {
        DagExecutionEngine engine = new DagExecutionEngine();

        // DAG shape: Task 1 -> Task 2 & Task 3 (in parallel) -> Task 4
        DagTask task1 = new DagTask(1001L, 1L, List.of(), "Task 1".getBytes(StandardCharsets.UTF_8));
        DagTask task2 = new DagTask(1002L, 2L, List.of(1L), "Task 2".getBytes(StandardCharsets.UTF_8));
        DagTask task3 = new DagTask(1003L, 3L, List.of(1L), "Task 3".getBytes(StandardCharsets.UTF_8));
        DagTask task4 = new DagTask(1004L, 4L, List.of(2L, 3L), "Task 4".getBytes(StandardCharsets.UTF_8));

        List<DagTask> tasks = List.of(task4, task2, task1, task3); // Unordered input
        List<Long> executionOrder = Collections.synchronizedList(new ArrayList<>());

        engine.executeDag(tasks, task -> {
            executionOrder.add(task.taskId());
        });

        assertThat(executionOrder).hasSize(4);
        assertThat(executionOrder.get(0)).isEqualTo(1L); // Task 1 must be first
        assertThat(executionOrder.get(3)).isEqualTo(4L); // Task 4 must be last
        assertThat(executionOrder).contains(2L, 3L);

        // Verify idempotency: executing same tasks again executes 0 tasks
        AtomicInteger rerunCount = new AtomicInteger(0);
        engine.executeDag(tasks, task -> rerunCount.incrementAndGet());
        assertThat(rerunCount.get())
                .as("Idempotent tasks must not be re-executed")
                .isZero();
    }

    @Test
    void testDagPayloadSbeSerialization() {
        DagTask original = new DagTask(
                99999L,
                42L,
                List.of(10L, 20L, 30L),
                "Binary DAG Workload".getBytes(StandardCharsets.UTF_8)
        );

        byte[] encoded = DagPayloadCodec.encode(
                original.idempotencyKey(),
                original.taskId(),
                original.dependencies(),
                original.taskData()
        );

        DagTask decoded = DagPayloadCodec.decode(encoded);

        assertThat(decoded.idempotencyKey()).isEqualTo(original.idempotencyKey());
        assertThat(decoded.taskId()).isEqualTo(original.taskId());
        assertThat(decoded.dependencies()).isEqualTo(original.dependencies());
        assertThat(decoded.taskData()).isEqualTo(original.taskData());
    }
}
