# Getting Started

`lauren-jobs` defers work that must survive a restart, be retried or run later. Use it instead of
`BackgroundTasks` (which runs after the response, in the request's own task, and is lost if the
process dies) when losing the work would hurt.

## What you'll learn

- How to install `lauren-jobs`
- How to define a job, handle it with DI and enqueue it
- How to run workers and test them

## Prerequisites

- Python 3.11+
- A Lauren application (`pip install lauren`, version 1.13.0 or newer)

## Next steps

- [Installation](installation.md)
- [Quick Start](quick-start.md)
