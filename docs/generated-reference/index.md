# lauren-jobs API Reference

The complete public surface of `lauren_jobs`. This page is generated from the installed package by `scripts/generate_api_docs.py`; edit the source docstrings, not this file.

## `JobsModule`

```python
class JobsModule:
```

Companion module for lauren-jobs.

Usage:

```python
@module(imports=[JobsModule.for_root()])
class AppModule:
    pass
```

### `for_root`

```python
@classmethod
def for_root(cls, config: JobsConfig | None = None) -> type:
```

Return a fully-wired `@module` ready for `imports=[]`.

- `config` — Configuration instance. Uses defaults when `None`.

### `for_testing`

```python
@classmethod
def for_testing(cls) -> type:
```

Return a module wired with safe test defaults (no external calls).

Usage:

```python
@module(imports=[JobsModule.for_testing()])
class TestAppModule:
    pass
```

## `JobsService`

```python
class JobsService:
```

Injectable singleton that owns the job configuration.

Inject it via the constructor: `def __init__(self, svc: JobsService)`. The execution model (enqueue, leases, retries, schedules) is added here as the package grows; today the service exposes the configuration it was constructed with so callers and tests can inspect it.

### `config`

```python
@property
def config(self) -> JobsConfig:
```

The configuration this service was constructed with.

## `JobsConfig`

```python
@dataclass
class JobsConfig:
```

Configuration for `JobsService`.

The fields are intentionally small: this is the package scaffold, and the job model (retries, leases, schedules, backends) is added as the service grows. Keep the dataclass plain — it is a wire type and must not depend on the DI container.

### `example_setting`

```python
example_setting: str = "default"
```
