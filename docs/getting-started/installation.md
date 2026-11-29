# Installation

## Minimal install

```bash
pip install lauren-jobs
```

## With optional extras

```bash
# If the package defines optional extras, list them here:
# pip install "lauren-jobs[redis]"
# pip install "lauren-jobs[all]"
```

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
