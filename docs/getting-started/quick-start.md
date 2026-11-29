# Quick Start

TODO: a minimal, end-to-end working example that a reader can copy-paste and run.

```python
from lauren import LaurenFactory, module
from lauren_jobs import JobsModule

@module(imports=[JobsModule.for_root()])
class AppModule:
    pass

app = LaurenFactory.create(AppModule)
```

## What's next

- [Guides](../guides/index.md)
- [API Reference](../reference/index.md)
