# `core/graph` Purpose

This folder implements graph-building and graph-compilation primitives.

## Responsibilities
- Builder APIs for nodes, edges, and conditional branches.
- Compiled graph metadata used by the runtime scheduler.
- Validation rules for graph integrity before execution.

## File Map

### `mod.rs`
- Public export surface for graph builder, compiled graph, errors, and graph specs.

### `types.rs`
- Defines graph-native metadata:
  - `GraphNodeSpec`
  - `GraphEdgeKind`
  - `GraphEdgeSpec`
  - `GraphDefinition`

### `error.rs`
- Defines `GraphError` for:
  - duplicate nodes/channels
  - unknown node/channel references
  - conditional branch conflicts
  - graph validation failures

### `builder.rs`
- Implements `GraphBuilder`:
  - channel/node registration
  - trigger registration
  - direct and conditional edges
  - graph validation
  - build/compile entry points

### `compiled.rs`
- Implements `CompiledGraph`:
  - conversion from graph definition to scheduler specs
  - runtime loop bridging (`run` / `run_with_stream`)
  - compiled metadata accessors
  - integration tests with runtime loop

## Current Coverage
- Implemented:
  - deterministic graph builder for channels/nodes/edges
  - conditional branch conflict validation
  - graph compilation into runtime scheduler metadata
  - direct runtime execution bridge through `LoopEngine`
- Planned next:
  - richer conditional routing semantics tied to command outputs
  - subgraph composition APIs and parent/child graph boundaries
