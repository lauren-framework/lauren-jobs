# lauren-jobs

TODO: one-paragraph description.

## Installation

```bash
pip install lauren-jobs
```

## Quick start

```python
from lauren import LaurenFactory, module
from lauren_jobs import JobsModule

@module(imports=[JobsModule.for_root()])
class AppModule:
    pass

app = LaurenFactory.create(AppModule)
```
