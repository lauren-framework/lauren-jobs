# Installation

## Minimal install

```bash
pip install lauren-jobs
```

## Optional extras

None in 0.1.0. The Redis (0.2.0) and Postgres (0.3.0) backends will arrive as extras.

## Development install

```bash
git clone https://github.com/lauren-framework/lauren-jobs
cd lauren-jobs
uv sync --extra dev
prek install
nox  # smoke test
```

## Verify

```python
import lauren_jobs

print(lauren_jobs.__version__)
```
