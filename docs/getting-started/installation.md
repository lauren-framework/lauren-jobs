# Installation

## Minimal install

```bash
pip install lauren-jobs
```

## Optional extras

| Extra | Adds |
|---|---|
| `lauren-jobs[redis]` | `RedisJobBackend` |
| `lauren-jobs[postgres]` | `PostgresJobBackend` |
| `lauren-jobs[otel]` | `OpenTelemetryJobsTelemetry` |

## Development install

```bash
git clone https://github.com/lauren-framework/lauren-jobs
cd lauren-jobs
uv sync --group dev --all-extras
uv run prek install
uv run nox  # static checks; the full test suite runs in GitHub Actions
```

## Verify

```python
import lauren_jobs

print(lauren_jobs.__version__)
```
