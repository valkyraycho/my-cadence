# my-cadence

A learning journey: reimplementing the [Cadence workflow engine](https://github.com/cadence-workflow/cadence) from scratch in Go.

The goal is a **distributed-lite** workflow engine — a `frontend` (public API), a `history` (event-sourcing core), and a `worker` (runs user code), communicating over plain HTTP, with durable history in SQLite. Along the way: event sourcing, deterministic replay, durable execution, and idiomatic Go.

## How the journey is run

- Each milestone is a **design brief** (in `docs/`) you build against, then we review the diff together.
- Tests are written **first** — they are the spec.
- Durable, small milestones; each ends runnable and reviewable.

## Milestones

| # | Milestone | Status |
|---|-----------|--------|
| 1 | Durable history + replay core | **current** — see [docs/milestone-1.md](docs/milestone-1.md) |
| 2 | Three-process topology over HTTP | planned |
| 3 | Activities + the decision loop | planned |
| 4 | Event-based timers (injectable clock) | planned |
| 5 | Signals | planned |
| 6 | The durability gauntlet (+ optional matching-lite) | planned |
