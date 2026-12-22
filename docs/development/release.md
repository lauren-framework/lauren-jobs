# Release Process

The version comes from the git tag, so there is no version to edit.

1. Merge the change to `dev` and wait for the full CI run there to pass.
2. In `CHANGELOG.md`, move the `[Unreleased]` entries to `[X.Y.Z] - YYYY-MM-DD` and add an empty
   `[Unreleased]` section. Merge that to `dev` too.
3. Merge `dev` into `main` and wait for CI.
4. Tag the merge commit and push only that tag: `git tag vX.Y.Z && git push origin vX.Y.Z`.

`release.yml` then checks the tag against the derived version, reruns lint and the tests (Linux and Windows; macOS runs on `dev` and `main`), builds and
inspects the archives, publishes to PyPI with trusted publishing and creates the GitHub release.

## One-time setup

- A GitHub environment named `pypi`, preferably with a required reviewer.
- A [trusted publisher](https://docs.pypi.org/trusted-publishers/) on PyPI for the project
  `lauren-jobs`, repository `lauren-framework/lauren-jobs`, workflow `release.yml`, environment `pypi`.
  Before the first release this is a *pending* publisher.
- For the optional manual dry run, the same on TestPyPI with an environment named `testpypi`.
