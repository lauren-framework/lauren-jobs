# Getting Started

`lauren-jobs` adds one module import to a Lauren application. That module
provides a `JobsConfig` value and an injectable `JobsService`, so application
code depends on the service interface instead of constructing it.

!!! note "Scaffold status"
    The package currently implements module wiring, the service and the
    configuration dataclass. The job execution model (retries, leases,
    schedules and backends) is planned; it is not available yet.

## What you'll learn

- How to install `lauren-jobs`
- How to wire the module into a Lauren application
- How to configure and inject `JobsService`
- Where to go next

## Prerequisites

- Python 3.11 or newer
- A Lauren application (`pip install lauren`)
- `lauren-jobs` installed in the same environment

## Next steps

- [Installation](installation.md)
- [Quick Start](quick-start.md)
