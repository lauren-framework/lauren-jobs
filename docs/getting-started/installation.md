# Installation

## Requirements

- Python 3.11 or newer
- [Lauren](https://pypi.org/project/lauren/) 1.13 or newer

## Install with pip

```bash
pip install lauren-jobs
```

## Install with uv

```bash
uv add lauren-jobs
```

## Development install

Clone the repository and install the locked development environment:

```bash
git clone https://github.com/lauren-framework/lauren-jobs
cd lauren-jobs
uv sync --group dev
prek install
uv run nox
```

- `uv sync --group dev` installs the package and the tooling from the `dev`
  dependency group. There is no `dev` extra; development tools are never
  published with the package.
- `prek install` installs the commit and push hooks.
- `uv run nox` runs the default sessions: `lint`, `typecheck`, `tests`,
  `build_check` and `prek`.

Run individual checks with `uv run nox -s <session>`, for example
`uv run nox -s docs` or `uv run nox -s llms_check`.

## Verify the install

```bash
uv run python -c "import lauren_jobs; print(lauren_jobs.__version__)"
```

The version is derived from git tags by `setuptools-scm`; an installed wheel
reports the tag it was built from. See [Versioning](../development/versioning.md)
for the full scheme.
