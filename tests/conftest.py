from __future__ import annotations

import pytest

from tests import support


@pytest.fixture(autouse=True)
def _reset_unit_of_work() -> None:
    support.UnitOfWork.created = 0
    support.UnitOfWork.closed = 0
