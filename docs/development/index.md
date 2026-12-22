# Development

## Setup

```bash
git clone https://github.com/lauren-framework/lauren-jobs
cd lauren-jobs
uv sync --group dev --all-extras
uv run prek install
uv run nox
```

## Design principles

1. **Hard deps stay minimal.** Every import in `dependencies` adds to every user's environment. Use optional extras for heavy backends.
2. **Pure dataclasses for wire types.** Avoid pydantic unless the public API demands it.
3. **No hidden DI magic.** Every wiring decision is visible in the module's `providers=` list.
4. **CI runs the full suite, you do not.** Locally run the static checks (`uv run nox`) and the test files that cover your change.
5. **`llms-full.txt` is the second README.** Every public symbol must appear there.

## Branching strategy

- `main` — always releasable; receives `dev` once its CI is green
- `dev` — integration branch and base of every pull request; the full suite runs here
- `feat/*` — new features
- `fix/*` — bug fixes
- `chore/*` — tooling and docs changes

## Commit message format

```
<type>: <short summary>

Types: feat, fix, docs, chore, test, refactor
```

## Definition of done

- [ ] `uv run nox` passes, and the test files covering the change pass
- [ ] CI is green on `dev` after the merge
- [ ] New public names in `__all__` and `llms-full.txt`
- [ ] Unit + integration tests added
- [ ] `CHANGELOG.md` updated under `[Unreleased]`
