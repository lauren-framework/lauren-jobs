"""``python -m lauren_jobs work app.main:AppModule``."""

from __future__ import annotations

import sys

from ._cli import main

if __name__ == "__main__":
    sys.exit(main())
