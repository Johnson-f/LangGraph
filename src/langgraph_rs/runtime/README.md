# `runtime` Purpose

This folder executes compiled graphs using a Pregel-style superstep loop.

## Responsibilities
- Drive tick/after-tick lifecycle.
- Coordinate concurrency, retries, and task completion.
- Emit stream events and enforce interrupt behavior.

## Status
- `loop`: implemented initial deterministic sync loop engine.
- `runner`: implemented sync task execution policy + retries + optional task memoization cache.
- `interrupts`: implemented selector/policy helpers for loop interruption points.
- `streaming`: implemented structured stream event model + sink trait, including interrupt/resume and task-cache lifecycle events.
