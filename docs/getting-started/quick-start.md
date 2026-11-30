# Quick Start

This example wires the module, supplies a configuration value, and injects
`JobsService` into an application service.

```python
from lauren import LaurenFactory, Scope, injectable, module
from lauren_jobs import JobsConfig, JobsModule, JobsService


@injectable(scope=Scope.SINGLETON)
class ReportService:
    def __init__(self, jobs: JobsService) -> None:
        self._jobs = jobs

    @property
    def example_setting(self) -> str:
        return self._jobs.config.example_setting


@module(
    imports=[JobsModule.for_root(JobsConfig(example_setting="reports"))],
    providers=[ReportService],
)
class AppModule:
    pass


app = LaurenFactory.create(AppModule)
```

What happened:

1. `JobsModule.for_root(config)` returns a `@module` that provides the
   `JobsConfig` value, provides `JobsService`, and exports the service.
2. Importing that module makes both providers visible to `ReportService`, so
   Lauren resolves the `JobsService` constructor argument.
3. `JobsService` is a singleton whose `.config` property is read-only.

## Testing

`JobsModule.for_testing()` returns the same wiring with default configuration,
so tests do not depend on production settings:

```python
from lauren import module
from lauren_jobs import JobsModule


@module(imports=[JobsModule.for_testing()])
class TestAppModule:
    pass
```

## Current status

!!! warning "No execution engine yet"
    The module, service and configuration work today. Enqueueing jobs, retries,
    leases, schedules and pluggable backends are planned and are not implemented.
    Do not rely on them in production code.

## Next steps

- [Usage Guide](../guides/quickstart.md) — configuration, injection and testing
- [API Reference](../reference/index.md) — signatures and docstrings
