# AGENTS.md

Task-lookup and invariants for AI agents working in this repository.

## Quick task lookup

| Task | File(s) to touch |
|---|---|
| Add a new public service | `src/lauren_jobs/_service.py`, `__init__.py`, `llms-full.txt` |
| Change configuration | `src/lauren_jobs/_config.py` |
| Change module wiring | `src/lauren_jobs/_module.py` |
| Add optional dep/extra | `pyproject.toml`, `noxfile.py` (`tests_extras`), `tests.yml` (`extras-matrix`) |
| Add unit test | `tests/unit/test_*.py` |
| Add integration test | `tests/integration/test_*.py` |
| Update docs | `docs/guides/*.md` |
| Update public API docs | `llms.txt`, `llms-full.txt`, run `nox -s llms_check` |

## Definition of done

- [ ] `nox` passes (lint + tests + format + build + llms_check + prek)
- [ ] New public names added to `__all__` and `llms-full.txt`
- [ ] Unit test exercises the new code without DI
- [ ] Integration test covers the new behaviour end-to-end
- [ ] Import guards added and `tests_extras` session extended if optional dep introduced
- [ ] `CHANGELOG.md` updated under `[Unreleased]`

## Error lookup

| Error | Cause | Fix |
|---|---|---|
| `MissingProviderError` | Service not in `providers=` | Add to module providers list |
| `ModuleExportViolation` | Exporting token not owned | Only export what this module declares |
| `DIScopeViolationError` | SINGLETON → REQUEST dependency | Fix scope or restructure |
| `llms-full.txt out of sync` | New `__all__` entry not in file | Run `nox -s llms_check`, update file |
