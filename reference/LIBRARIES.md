# Aegis Library Context

## Core Execution & Storage

### Simple Binary Encoding (SBE) (`uk.co.real-logic:sbe-all:1.33.0`)
- **What:** High-performance, zero-copy message encoder/decoder.
- **Why:** Replaces JSON/Protobuf object allocation. Generates Java code from XML schema.
- **Role:** Encodes Raft RPCs and WAL entries directly to memory.

### Agrona (`org.agrona:agrona:1.21.1`)
- **What:** High-performance data structures and utility methods.
- **Why:** Required runtime dependency for SBE generated code.
- **Role:** Provides `UnsafeBuffer` to map SBE schemas to raw memory addresses, bypassing JVM bounds checks.

### LMAX Disruptor (`com.lmax:disruptor:4.0.0`)
- **What:** Lock-free inter-thread messaging Ring Buffer.
- **Why:** Avoids context switching from Java lock-based queues.
- **Role:** Passes committed WAL offsets from network thread to the single-writer State Machine thread.

## Networking (gRPC Stack)

### gRPC Netty (`io.grpc:grpc-netty-shaded:1.64.0`)
- **What:** Google's RPC framework running over Netty.
- **Why:** Multiplexed HTTP/2 async networking.
- **Role:** Transport layer for Raft consensus and Client API.

### gRPC Protobuf & Stub (`io.grpc:grpc-protobuf:1.64.0`, `grpc-stub`)
- **What:** Protobuf compiler bindings for gRPC.
- **Why:** Defines the RPC service interfaces.
- **Role:** We use Protobuf just to define the RPC envelopes (`AegisRaftGrpc`). The actual payload is bytes containing zero-copy SBE messages.

### Tomcat Annotations (`org.apache.tomcat:annotations-api:6.0.53`)
- **What:** `javax.annotation.Generated` support.
- **Why:** gRPC generated code requires this annotation class at compile time (CompileOnly).
- **Role:** Fixes compilation errors in gRPC generated stubs.

## Build & Testing

### Protobuf Plugin (`com.google.protobuf:0.9.4`)
- **What:** Gradle plugin to compile `.proto` files.
- **Role:** Triggers `protoc` to generate gRPC Java service stubs during the build phase.

### JUnit 5 (`org.junit:junit-bom:6.0.0`, `junit-jupiter`, `junit-platform-launcher`)
- **What:** Standard Java testing framework.
- **Role:** Executes unit tests and (later) chaos engineering fault-injection tests.
