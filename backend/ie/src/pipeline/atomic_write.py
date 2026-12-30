"""Write files that must be either absent or complete.

Every chunked stage (retrieval, BioBERT filtering, Gemma extraction) skips a
chunk whose file already exists, and ``extraction_predicted.json`` marks a run
finished. A file truncated by a kill — SLURM timeout, reboot — would therefore
count as done and its rows would be lost.

Runs inside the Gemma env too, which is Python 3.11: keep it 3.11-compatible.
"""

from __future__ import annotations

import os
from contextlib import contextmanager
from typing import TYPE_CHECKING, TextIO

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

    import pandas as pd


def write_tsv_atomically(df: pd.DataFrame, path: Path) -> None:
    """Write *df* as TSV, byte-identical to ``df.to_csv(path, sep="\\t",
    index=False)``, so that *path* only ever appears complete."""
    with _open_atomically(path) as f:
        df.to_csv(f, sep="\t", index=False)


def write_text_atomically(text: str, path: Path) -> None:
    """Write *text* as UTF-8 so that *path* only ever appears complete."""
    with _open_atomically(path) as f:
        f.write(text)


@contextmanager
def _open_atomically(path: Path) -> Iterator[TextIO]:
    """Yield ``<path>.tmp`` in the same folder; rename it onto *path* only if
    the block finishes.

    The temporary name ends in ``.tmp``, so no skip check or ``*.tsv`` /
    ``*.json`` glob mistakes a leftover for the real file; the next write
    replaces it.
    """
    tmp = path.with_name(f"{path.name}.tmp")
    with tmp.open("w", encoding="utf-8", newline="") as f:
        yield f
        f.flush()
        # Without fsync a power loss after the rename can leave an empty file.
        os.fsync(f.fileno())
    tmp.replace(path)
