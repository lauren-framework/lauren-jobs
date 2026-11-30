# lauren-jobs

`lauren-jobs` is the background-jobs companion package for the
[Lauren web framework](https://github.com/lauren-framework/lauren-framework).
It plugs into Lauren's dependency injection container: `JobsModule.for_root()`
wires a `JobsService` singleton and a `JobsConfig` value into your application,
and your own injectables receive the service through normal constructor
injection.

!!! note "Project status"
    This package is a scaffold. Module wiring, the injectable service and the
    configuration dataclass are implemented; the job execution model —
    enqueueing, retries, leases, schedules and pluggable backends — is planned,
    not shipped. The documentation says so wherever it matters.

## Installation

```bash
pip install lauren-jobs
```

## Quick start

```python
from lauren import LaurenFactory, module
from lauren_jobs import JobsModule


@module(imports=[JobsModule.for_root()])
class AppModule:
    pass


app = LaurenFactory.create(AppModule)
```

## Learn more

- [Installation](getting-started/installation.md) — install, develop and verify
- [Quick Start](getting-started/quick-start.md) — wire, configure and inject
- [Usage Guide](guides/quickstart.md) — the module, service and test wiring
- [API Reference](reference/index.md) — the three public symbols
