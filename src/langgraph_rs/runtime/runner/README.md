# `runtime/runner` Purpose

This folder runs prepared tasks with retry policy and normalized failure handling.

## Design Rule
- Runner owns task execution attempts and retry decisions.
- Loop delegates execution policy to runner, then applies resulting writes.
- Retry behavior is deterministic for identical error sequences.

## File Map

### `mod.rs`
- Public export surface for runner config, error, request/result, and executor.

### `types.rs`
- Defines:
  - `RunnerConfig`
  - `TaskExecutionRequest`
  - `TaskExecutionResult`

### `error.rs`
- Defines `RunnerError` for terminal execution failures after retry policy.

### `engine.rs`
- Implements `TaskRunner`:
  - invokes node execution through `LoopNodeRunner`
  - retries `Retryable` errors up to configured attempt budget
  - optionally memoizes task results via `cache::base::Cache`
  - returns normalized success/failure envelopes
- Includes runner unit tests for success-after-retry and retry exhaustion.

## Current Coverage
- Implemented:
  - sync retry policy for `Retryable` node errors
  - deterministic attempt accounting
  - optional cache hit/miss/store memoization path
  - structured task lifecycle stream emission
  - integration-ready API for loop execution
- Planned next:
  - async/concurrent task execution policy
  - configurable backoff/jitter strategies
