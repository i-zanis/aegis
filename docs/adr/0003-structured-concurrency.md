# ADR 0003: Structured Concurrency for DAG Execution
**Context:** Need a concurrency model for executing DAG branches. Options: `CompletableFuture` (async callbacks) or Virtual Threads with `StructuredTaskScope`.
**Decision:** Use Virtual Threads with `StructuredTaskScope.fork()`.
**Reason:** `CompletableFuture` chains are prone to thread leaks on failure and lack strict parent-child lifecycle binding. `StructuredTaskScope` guarantees structured concurrency, ensuring child threads are cancelled cleanly if a sibling branch fails, which maps perfectly to our DAG failure semantics.
