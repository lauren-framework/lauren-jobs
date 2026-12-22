# Security policy

## Supported versions

Only the latest release receives security fixes.

## Reporting a vulnerability

Do not open a public issue. Report it privately through
[GitHub security advisories](https://github.com/lauren-framework/lauren-jobs/security/advisories/new)
with the affected version, the impact and the steps to reproduce it.

## What to know when deploying

- **The job store is trusted input to handlers.** Payloads are JSON, validated against the declared
  type and never unpickled, and only job types in `jobs=[...]` can run. Still, anyone who can write to
  the Redis database or PostgreSQL tables can enqueue any registered job. Require authentication and
  TLS, and do not share the store with untrusted applications.
- **Payloads, results and error tracebacks are stored in clear text.** Enqueue ids, not secrets.
- **Dead jobs are kept until purged**, with their payloads. Include them in your retention policy.
- **Delivery is at-least-once.** A handler that moves money or grants access must be idempotent.
