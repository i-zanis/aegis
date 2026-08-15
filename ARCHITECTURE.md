# Aegis: High-Performance Distributed Execution Engine

## 1. Goal and Non-Goals
**Goal:** Build a high-throughput, fault-tolerant DAG execution engine. Bypass databases for mechanical sympathy. Educational focus on custom consensus.
**Out of scope:** Multi-leader active-active, WASM sandboxing, UI.

## 2. Core Decisions (The Bare-Metal Engine)
* **Storage:** Custom WAL uses Java 25 `MemorySegment`. Zero allocation.
* **Serialization:** SBE (Simple Binary Encoding) for zero-copy mapping to `MemorySegment`.
* **Consensus:** Custom Raft over gRPC (Educational). Migrating to Apache Ratis in Phase 12.
* **Concurrency:** LMAX Disruptor isolates single-writer state machine.
* **Execution:** Virtual Threads use `StructuredTaskScope.fork()`.

## 3. Architecture Context

```mermaid
flowchart TD
    subgraph Node[Aegis Node C4 Component]
        GRPC[gRPC Receiver<br/>grpc-java]
        WAL[(MemorySegment WAL<br/>FFM API + SBE)]
        Disruptor([LMAX Disruptor<br/>Ring Buffer])
        SM[State Machine Applier<br/>Pinned Thread]
    end
    
    GRPC -- Appends SBE entries --> WAL
    GRPC -- Publishes offset --> Disruptor
    Disruptor -- Consumes events --> SM
    SM -- Checkpoints DAG state & Idempotency --> WAL
```

## 4. Design at the Right Altitude
* **Hot Path:** Leader receives DAG -> Appends WAL -> Replicates via gRPC -> Commits -> Publishes to Disruptor -> State Machine executes.
* **Worker Dispatch:** gRPC receiver writes SBE to WAL. Receiver publishes offset to Disruptor. Pinned thread consumes Disruptor.
* **Execution Payload:** DAG branches use `StructuredTaskScope.fork()`. Engine appends state transitions to WAL before I/O.
* **Testing:** Java-agent bytecode manipulation for fault injection.

## 5. Risks and rollback
* Risk: Custom WAL corruption. Rollback: Snapshot replays.
* Risk: Custom Raft split-brain. Rollback: Swap to Ratis.
* Risk: `StructuredTaskScope` limiting DAG shapes. Rollback: Refactor to explicit CompletableFuture graph.