package org.aegis.pipeline;

import org.aegis.execution.DagExecutionEngine;
import org.aegis.execution.DagPayloadCodec;
import org.aegis.execution.DagTask;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

class DisruptorPipelineTest {

    @Test
    void testDisruptorConsumesCommittedEventsSequentiallyOnPinnedThread() throws Exception {
        DagExecutionEngine engine = new DagExecutionEngine();
        CountDownLatch latch = new CountDownLatch(1);
        AtomicBoolean isVirtualThread = new AtomicBoolean(false);
        AtomicReference<DagTask> executedTask = new AtomicReference<>();

        try (DisruptorDispatcher dispatcher = new DisruptorDispatcher(engine, task -> {
            isVirtualThread.set(Thread.currentThread().isVirtual());
            executedTask.set(task);
            latch.countDown();
        })) {
            byte[] sbePayload = DagPayloadCodec.encode(
                    77777L,
                    101L,
                    List.of(),
                    "Disruptor Payload".getBytes(StandardCharsets.UTF_8)
            );

            dispatcher.publish(1L, 1L, sbePayload);

            boolean completed = latch.await(3, TimeUnit.SECONDS);
            assertThat(completed).as("Disruptor consumer should process event").isTrue();

            assertThat(isVirtualThread.get())
                    .as("DAG branch must execute on Virtual Thread via StructuredTaskScope")
                    .isTrue();
            assertThat(executedTask.get()).isNotNull();
            assertThat(executedTask.get().idempotencyKey()).isEqualTo(77777L);
            assertThat(executedTask.get().taskId()).isEqualTo(101L);
            assertThat(new String(executedTask.get().taskData(), StandardCharsets.UTF_8)).isEqualTo("Disruptor Payload");
        }
    }
}
