# Versioning

This package uses [Semantic Versioning](https://semver.org/).

Versions are derived from git tags via `setuptools-scm`:

| Git state | `__version__` |
|---|---|
| On tag `v1.2.3` | `"1.2.3"` |
| 5 commits after `v1.2.3` | `"1.2.3.post5+g<hash>"` |
| Uncommitted changes | `"1.2.3.post5+g<hash>.d<date>"` |
| No tags at all | `"0.0.0+unknown"` |

To see the current version:

```bash
python -c "import lauren_jobs; print(lauren_jobs.__version__)"
```
