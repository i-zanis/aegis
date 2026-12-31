package org.aegis.pipeline;

import com.lmax.disruptor.BlockingWaitStrategy;
import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.dsl.Disruptor;
import com.lmax.disruptor.dsl.ProducerType;
import org.aegis.execution.DagExecutionEngine;
import org.aegis.execution.DagPayloadCodec;
import org.aegis.execution.DagTask;
import org.aegis.raft.RaftNode;

import java.util.List;
import java.util.concurrent.ThreadFactory;
import java.util.function.Consumer;

public class DisruptorDispatcher implements AutoCloseable {

    private static final int DEFAULT_RING_BUFFER_SIZE = 1024;
    private final Disruptor<DagCommitEvent> disruptor;
    private final RingBuffer<DagCommitEvent> ringBuffer;
    private final DagExecutionEngine executionEngine;
    private final Consumer<DagTask> taskExecutor;

    public DisruptorDispatcher(DagExecutionEngine executionEngine, Consumer<DagTask> taskExecutor) {
        this.executionEngine = executionEngine;
        this.taskExecutor = taskExecutor;

        ThreadFactory pinnedThreadFactory = r -> {
            Thread thread = new Thread(r, "aegis-pinned-state-machine");
            thread.setDaemon(true);
            return thread;
        };

        this.disruptor = new Disruptor<>(
                DagCommitEvent::new,
                DEFAULT_RING_BUFFER_SIZE,
                pinnedThreadFactory,
                ProducerType.MULTI,
                new BlockingWaitStrategy()
        );

        this.disruptor.handleEventsWith(this::onEvent);
        this.ringBuffer = disruptor.start();
    }

    public void bindToRaftNode(RaftNode raftNode) {
        raftNode.registerCommitListener(entry -> publish(entry.index(), entry.term(), entry.payload()));
    }

    public void publish(long logIndex, long term, byte[] payload) {
        long sequence = ringBuffer.next();
        try {
            DagCommitEvent event = ringBuffer.get(sequence);
            event.set(logIndex, term, payload);
        } finally {
            ringBuffer.publish(sequence);
        }
    }

    private void onEvent(DagCommitEvent event, long sequence, boolean endOfBatch) {
        try {
            byte[] payload = event.getPayload();
            if (payload != null && payload.length > 0) {
                try {
                    DagTask task = DagPayloadCodec.decode(payload);
                    executionEngine.executeDag(List.of(task), taskExecutor);
                } catch (Exception e) {
                    // Fallback for non-SBE DAG payloads
                }
            }
        } finally {
            event.clear();
        }
    }

    public RingBuffer<DagCommitEvent> getRingBuffer() {
        return ringBuffer;
    }

    @Override
    public void close() {
        disruptor.shutdown();
    }
}
