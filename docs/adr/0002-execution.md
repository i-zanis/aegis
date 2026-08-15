# ADR 0002: Execution Sandboxing
**Context:** Need execution environment for DAGs. Options: Java Virtual Threads, WASM, GraalVM.
**Decision:** Use Java Virtual Threads. Defer WASM/GraalVM.
**Reason:** Target environment assumes trusted, internal workloads. WASM/GraalVM sandboxing introduces unacceptable JNI/FFI context-switching latency. Virtual Threads provide sufficient structural isolation for DAG branches while maintaining zero-overhead access to the underlying MemorySegment WAL.
