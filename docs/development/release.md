# Release Process

1. Review `git log` since the last tag for any unrecorded changes.
2. Update `CHANGELOG.md`: rename `[Unreleased]` to `[X.Y.Z] — YYYY-MM-DD`, add new `[Unreleased]` section.
3. Update `llms.txt` and `llms-full.txt` if the public API changed.
4. Commit: `git commit -m "chore: release vX.Y.Z"`
5. Tag: `git tag vX.Y.Z`
6. Push: `git push && git push --tags`
7. GitHub Actions `release.yml` builds, validates, and publishes to PyPI automatically.
