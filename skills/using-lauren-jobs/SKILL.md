---
name: using-lauren-jobs
description: Use when wiring the lauren-jobs scaffold into a Lauren application and injecting its configuration service.
version: "1.0"
---

# Using lauren-jobs

## Install

```bash
uv sync --group dev
```

The package is not published yet; for a checkout use `uv add --editable ../lauren-jobs`.

## Wire into a Lauren module

```python
from lauren import LaurenFactory, module
from lauren_jobs import JobsModule, JobsConfig


@module(
    imports=[
        JobsModule.for_root(JobsConfig(example_setting="custom")),
    ],
)
class AppModule:
    pass


app = LaurenFactory.create(AppModule)
```

## Inject the service

```python
from lauren import injectable, Scope
from lauren_jobs import JobsService


@injectable(scope=Scope.SINGLETON)
class MyService:
    def __init__(self, svc: JobsService) -> None:
        self._svc = svc
```

## Common errors

| Error | Cause | Fix |
|---|---|---|
| `MissingProviderError` | Module not in `imports=` | Add `JobsModule.for_root()` to the importing module |
| `llms-full.txt out of sync` | New symbol not documented | Run `nox -s llms_check` and update the file |
