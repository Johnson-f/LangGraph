# `core/scheduler` Purpose

This folder contains deterministic superstep planning and write-application logic.

## Design Rule
- Scheduler code must be deterministic for identical inputs.
- Channel state transitions happen through channel contracts only.
- Planning logic depends on channel versions + versions seen by nodes.

## File Map

### `mod.rs`
- Public export surface for scheduler state, planning, apply logic, and errors.

### `state.rs`
- Defines scheduler state contracts:
  - `SchedulerCheckpoint`
  - `ChannelVersions`
  - `VersionsSeen`
  - `TriggerToNodes`
  - `NodeScheduleSpec`
  - `TaskWrites`
- Includes `TaskWrites::from_execution_result` to convert node execution output into scheduler writes.
- Defines `DEFAULT_TASKS_CHANNEL` as `__pregel_tasks`.

### `apply.rs`
- Implements `apply_writes(...)`.
- Responsibilities:
  - deterministic task-write sorting
  - versions-seen updates
  - trigger channel `consume()`
  - grouped channel `update()`
  - step bump via empty updates
  - final-step `finish()` handling
- Includes reserved write channel filtering and apply summary output.

### `plan.rs`
- Implements:
  - `build_trigger_to_nodes(...)`
  - `is_node_triggered(...)`
  - `plan_next_tasks(...)`
- Responsibilities:
  - determine candidate nodes from updated channels
  - check trigger availability/version advancement
  - produce deterministic pull-task descriptors

### `error.rs`
- Defines `SchedulerError`:
  - channel operation failures
  - send serialization failures

## Current Coverage
- Implemented:
  - deterministic write application
  - trigger map generation
  - next-task planning from versions/triggers
  - scheduler unit tests for apply and planning paths
- Planned next:
  - push-task planning parity (`Send` fan-out task paths) closer to Python Pregel behavior
  - richer metadata required by runtime/checkpoint history APIs
