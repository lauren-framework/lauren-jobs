# Development

## Setup

```bash
git clone https://github.com/lauren-framework/lauren-jobs
cd lauren-jobs
uv sync --extra dev
prek install
nox
```

## Design principles

1. **Hard deps stay minimal.** Every import in `dependencies` adds to every user's environment. Use optional extras for heavy backends.
2. **Pure dataclasses for wire types.** Avoid pydantic unless the public API demands it.
3. **No hidden DI magic.** Every wiring decision is visible in the module's `providers=` list.
4. **`nox` is the contract.** A green `nox` locally implies green CI.
5. **`llms-full.txt` is the second README.** Every public symbol must appear there.

## Branching strategy

- `main` — always releasable
- `feat/*` — new features, merged via PR
- `fix/*` — bug fixes
- `chore/*` — tooling and docs changes

## Commit message format

```
<type>: <short summary>

Types: feat, fix, docs, chore, test, refactor
```

## Definition of done

- [ ] `nox` passes
- [ ] New public names in `__all__` and `llms-full.txt`
- [ ] Unit + integration tests added
- [ ] `CHANGELOG.md` updated under `[Unreleased]`
