# ADR 0001: Consensus
**Context:** Need distributed consensus for WAL. Options: Custom Raft, Apache Ratis, Aeron.
**Decision:** Custom Raft over gRPC initially. Migrate to Apache Ratis (Phase 5).
**Reason:** Off-the-shelf consensus libraries (like Apache Ratis) dictate their own threading models and WAL formats. A custom Raft implementation is required to run consensus directly over our zero-copy `MemorySegment` and Disruptor pipeline without double-buffering or impedance mismatch.
