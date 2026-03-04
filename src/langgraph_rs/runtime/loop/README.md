# `runtime/loop` Purpose

This folder implements the main deterministic execution loop for graph runs.

## Design Rule
- The loop coordinates scheduler + channels + checkpointer.
- Task execution is delegated through a runner trait.
- Supersteps are deterministic for identical checkpoint/channel inputs.

## File Map

### `mod.rs`
- Public export surface for loop engine, errors, and loop contracts.

### `types.rs`
- Defines:
  - `LoopConfig`
  - `LoopNodeRunner`
  - `LoopStatus`
  - `LoopTaskReport`
  - `LoopRunSummary`

### `error.rs`
- Defines `LoopError` for:
  - scheduler/checkpoint/channel errors
  - missing node specs
  - task execution failures

### `engine.rs`
- Implements `LoopEngine`:
  - checkpoint load/restore
  - input write application
  - superstep planning (`plan_next_tasks`)
  - task execution via `LoopNodeRunner`
  - write application (`apply_writes`)
  - checkpoint persistence (`CheckpointSaver`)
- Includes loop unit tests for:
  - normal execution and persistence
  - recursion limit behavior
  - task failure propagation

## Current Coverage
- Implemented:
  - deterministic sync loop kernel
  - checkpoint restore + per-step persist
  - scheduler-integrated planning/apply cycle
  - backend-agnostic runner interface
  - runtime streaming emission hooks (`run_with_stream`)
  - cache-aware loop entrypoint (`run_with_stream_and_cache`) for runner-level task memoization
  - interrupt selector integration (`interrupt_before`, `interrupt_after`)
  - resume signal stream emission (`resume_applied`)
- Planned next:
  - async execution loop variant
