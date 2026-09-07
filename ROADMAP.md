# Aegis Roadmap

## Phase 1: Serialization & Transport
**Goal:** Define zero-copy binary protocol and network boundaries.
- [x] Define SBE (Simple Binary Encoding) schemas for Raft RPCs and DAG payloads.
- [x] Scaffold gRPC Netty server/clients.

## Phase 2: Storage Engine (WAL)
**Goal:** Zero-copy durable persistence.
- [x] Implement `MemorySegment` WAL.
- [ ] Add log segment rotation.
- [ ] Implement crash recovery reader mapping SBE structs.

## Phase 3: Leader Election (Custom Raft)
**Goal:** Cluster leadership.
- [ ] Implement randomized timeouts.
- [ ] Handle `RequestVote` RPCs.
- [ ] Transition states (Follower -> Candidate -> Leader).

## Phase 4: Log Replication (Custom Raft)
**Goal:** Replicate state consistently.
- [ ] Implement `AppendEntries` RPC.
- [ ] Handle log inconsistencies.
- [ ] Advance commit index safely.

## Phase 5: Cluster Membership
**Goal:** Dynamic topology.
- [ ] Implement Raft Joint Consensus.
- [ ] Support node add/remove without downtime.

## Phase 6: Snapshotting & Compaction
**Goal:** Prevent infinite disk growth.
- [ ] Implement state machine snapshots.
- [ ] Truncate WAL behind snapshot index.

## Phase 7: Dispatch Pipeline
**Goal:** High-throughput state application.
- [ ] Wire gRPC receiver to WAL.
- [ ] Publish committed offsets to LMAX Disruptor.
- [ ] Pin consumer thread.

## Phase 8: DAG Scheduler & Idempotency
**Goal:** Execute dependency graphs safely.
- [ ] Store Idempotency Keys in WAL state machine.
- [ ] Parse DAG topologies.
- [ ] Dispatch execution layers via `StructuredTaskScope.fork()`.

## Phase 9: Client API
**Goal:** External submission.
- [ ] Build gRPC submission endpoint.
- [ ] Expose status polling.

## Phase 10: Observability
**Goal:** Debugging and tuning.
- [ ] Integrate Micrometer.
- [ ] Expose Prometheus metrics (WAL latency, RingBuffer depth).

## Phase 11: Chaos Engineering
**Goal:** Prove reliability.
- [ ] Build Java-agent fault injection.
- [ ] Simulate network partitions and disk stalls.
- [ ] Verify linearizability.

## Phase 12: Production Consensus (Optional)
**Goal:** Enterprise readiness.
- [ ] Swap custom Raft for Apache Ratis.
