# Contributing

## Setup

```bash
git clone https://github.com/lauren-framework/lauren-jobs
cd lauren-jobs
uv sync --extra dev
prek install        # wire the git commit hook
nox                 # smoke test — should be green
```

## Making changes

1. Create a branch: `git checkout -b feat/my-feature`
2. Make your changes
3. Run `nox` to verify lint + tests + typecheck
4. Update `CHANGELOG.md` under `[Unreleased]`
5. Open a pull request

## Testing

```bash
nox -s tests_unit           # fast, no external deps
nox -s tests_integration    # requires lauren installed
nox -s coverage             # full coverage report
```

## Code style

- Ruff for linting and formatting (`nox -s lint`)
- Mypy strict type-checking (`nox -s typecheck`)
- All public names must appear in `__all__` and `llms-full.txt`

## Releasing

Tag the commit with `vX.Y.Z` — the release workflow publishes automatically.
