# `checkpoint/base` Purpose

This folder defines the canonical checkpoint contracts used by runtime and storage backends.

## Design Rule
- `checkpoint/base` owns shared types and saver APIs.
- Backend modules (`memory`, `sqlite`, `postgres`) should implement `CheckpointSaver`.
- Runtime/scheduler code should depend on these contracts, not backend-specific logic.

## File Map

### `mod.rs`
- Public export surface for checkpoint base types, errors, saver trait, and helper functions.

### `error.rs`
- Defines `CheckpointError`:
  - channel failures
  - invalid config
  - not-implemented operations
  - unsupported optional capabilities
  - storage/serialization failures

### `id.rs`
- Checkpoint identity helpers:
  - `next_checkpoint_id(clock_seq)`
  - `now_timestamp_string()`
- Uses monotonic millisecond ordering to keep IDs sortable.

### `types.rs`
- Shared checkpoint data model:
  - `Checkpoint`
  - `CheckpointConfig`
  - `CheckpointMetadata`
  - `CheckpointTuple`
  - `PendingWrite`
  - `ListCheckpointsQuery`
  - `PruneStrategy`
- Defines version/type aliases:
  - `ChannelVersions`
  - `VersionsSeen`
  - `CheckpointParents`
  - `MetadataMap`
- Includes helper utilities:
  - `empty_checkpoint`
  - `copy_checkpoint`
  - `create_checkpoint`
  - `get_checkpoint_id`
  - `get_serializable_checkpoint_metadata`
  - `write_idx_for_channel`
  - `is_excluded_metadata_key`

### `saver.rs`
- Defines `CheckpointSaver` trait with sync + async methods:
  - `get/get_tuple/list`
  - `put/put_writes`
  - `delete_thread`
  - optional capabilities (`delete_for_runs`, `copy_thread`, `prune`)
- Async methods default to sync behavior.
- Provides default version increment logic via `get_next_version`.

## Current Coverage
- Implemented:
  - canonical checkpoint types and metadata model
  - write-index reservation mapping for special channels
  - checkpoint creation/copy helpers
  - base saver contract with capability fallbacks
  - unit tests for ID monotonicity and key invariants
- Planned next:
  - concrete backend implementations in `checkpoint/memory`, `checkpoint/sqlite`, and `checkpoint/postgres`
