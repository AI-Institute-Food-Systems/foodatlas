"""Shared fixtures."""

from __future__ import annotations

from contextlib import contextmanager
from pathlib import Path
from typing import TYPE_CHECKING, Any
from unittest.mock import patch

import pandas as pd
import pytest

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator


@contextmanager
def _killed_while_writing(name_part: str) -> Iterator[None]:
    """Inside the block, ``DataFrame.to_csv`` into any file whose name contains
    *name_part* writes half a row and dies, as a SLURM timeout or reboot would;
    the block must end in that error."""
    real_to_csv = pd.DataFrame.to_csv

    def to_csv(self: pd.DataFrame, path_or_buf: Any = None, **kwargs: Any) -> Any:
        is_handle = hasattr(path_or_buf, "write")
        target = str(path_or_buf.name if is_handle else path_or_buf)
        if name_part not in target:
            return real_to_csv(self, path_or_buf, **kwargs)
        half_a_row = "pmcid\tsent"
        if is_handle:
            path_or_buf.write(half_a_row)
        else:
            Path(target).write_text(half_a_row)
        msg = f"killed while writing {target}"
        raise OSError(msg)

    with (
        patch.object(pd.DataFrame, "to_csv", to_csv),
        pytest.raises(OSError, match="killed while writing"),
    ):
        yield


@pytest.fixture
def killed_while_writing() -> Callable[[str], Any]:
    return _killed_while_writing
