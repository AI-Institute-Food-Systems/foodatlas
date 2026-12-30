"""tsv_to_json writes extraction_predicted.json — the only proof a run
finished — at the same path as before, and never leaves a truncated one."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pandas as pd
import pytest
from src.pipeline.extraction.parse_predictions import tsv_to_json

ROWS = {
    "pmcid": [123, 456],
    "section": ["ABSTRACT", "RESULTS"],
    "matched_query": ["cocoa", "tea"],
    "sentence": ["Cocoa has catechin.", "Tea has caffeine."],
    "prob": [0.99, 0.995],
    "response": ["food,chemical,concentration\ncocoa,catechin,", "tea,caffeine,"],
}


class _DyingFile:
    """Writes half of what it is given, then dies like a killed process."""

    def __init__(self, handle: Any) -> None:
        self._handle = handle

    def write(self, text: str) -> int:
        self._handle.write(text[: len(text) // 2])
        self._handle.flush()
        msg = "killed while writing"
        raise OSError(msg)

    def __enter__(self) -> _DyingFile:
        return self

    def __exit__(self, *_exc: object) -> None:
        self._handle.close()

    def __getattr__(self, name: str) -> Any:
        return getattr(self._handle, name)


def _write_predictions_tsv(folder: Path) -> Path:
    tsv = folder / "extraction_predicted.tsv"
    pd.DataFrame(ROWS).to_csv(tsv, sep="\t", index=False)
    return tsv


def test_json_lands_where_it_always_did_with_no_leftovers(tmp_path: Path) -> None:
    tsv = _write_predictions_tsv(tmp_path)

    tsv_to_json(str(tsv))

    data = json.loads((tmp_path / "extraction_predicted.json").read_text())
    assert [entry["pmcid"] for entry in data.values()] == [123, 456]
    assert sorted(p.name for p in tmp_path.iterdir()) == [
        "extraction_predicted.json",
        "extraction_predicted.tsv",
    ]


def test_json_write_killed_midway_leaves_no_json(tmp_path: Path) -> None:
    tsv = _write_predictions_tsv(tmp_path)
    real_open = Path.open

    def open_dying_on_json(self: Path, *args: Any, **kwargs: Any) -> Any:
        handle = real_open(self, *args, **kwargs)
        if self.name.startswith("extraction_predicted.json"):
            return _DyingFile(handle)
        return handle

    with (
        patch.object(Path, "open", open_dying_on_json),
        pytest.raises(OSError, match="killed while writing"),
    ):
        tsv_to_json(str(tsv))

    assert not (tmp_path / "extraction_predicted.json").exists()
