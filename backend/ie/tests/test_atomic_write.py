"""atomic_write: same bytes as a plain write, durable before it becomes
visible, or no file at all."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Any
from unittest.mock import patch

import pandas as pd
import pytest
from src.pipeline.atomic_write import write_text_atomically, write_tsv_atomically

if TYPE_CHECKING:
    from collections.abc import Callable

FRAME = pd.DataFrame(
    {
        "pmcid": ["PMC1", "PMC2", "PMC3"],
        "sentence": ["tab\tinside", 'quote " é', None],
        "answer": [0.9995238780975342, float("nan"), 1e-07],
        "count": [1, 2, 3],
    }
)


def test_tsv_has_the_same_bytes_as_plain_to_csv(tmp_path: Path) -> None:
    FRAME.to_csv(tmp_path / "plain.tsv", sep="\t", index=False)

    write_tsv_atomically(FRAME, tmp_path / "chunk_0000000.tsv")

    written = (tmp_path / "chunk_0000000.tsv").read_bytes()
    assert written == (tmp_path / "plain.tsv").read_bytes()
    assert list(tmp_path.glob("*.tmp")) == []


def test_text_has_the_same_bytes_as_plain_write_text(tmp_path: Path) -> None:
    text = '{\n    "0": {"text": "é\\tx", "prob": NaN}\n}'
    (tmp_path / "plain.json").write_text(text, encoding="utf-8")

    write_text_atomically(text, tmp_path / "extraction_predicted.json")

    written = (tmp_path / "extraction_predicted.json").read_bytes()
    assert written == (tmp_path / "plain.json").read_bytes()
    assert list(tmp_path.glob("*.tmp")) == []


def test_content_is_flushed_and_fsynced_before_the_rename(tmp_path: Path) -> None:
    """Renaming before fsync could expose an empty file after a power loss."""
    target = tmp_path / "chunk_0000000.tsv"
    tmp = tmp_path / "chunk_0000000.tsv.tmp"
    events: list[tuple[str, str]] = []
    real_replace = Path.replace

    def fsync(_fd: int) -> None:
        events.append(("fsync", tmp.read_text()))

    def replace(self: Path, destination: Any) -> Path:
        events.append(("replace", self.name))
        return real_replace(self, destination)

    with (
        patch("src.pipeline.atomic_write.os.fsync", side_effect=fsync),
        patch.object(Path, "replace", replace),
    ):
        write_tsv_atomically(FRAME, target)

    assert events == [
        ("fsync", FRAME.to_csv(sep="\t", index=False)),
        ("replace", "chunk_0000000.tsv.tmp"),
    ]


def test_tsv_write_killed_midway_leaves_no_file_under_the_final_name(
    tmp_path: Path, killed_while_writing: Callable[[str], Any]
) -> None:
    with killed_while_writing("chunk_0000000"):
        write_tsv_atomically(FRAME, tmp_path / "chunk_0000000.tsv")

    assert not (tmp_path / "chunk_0000000.tsv").exists()
    assert [p.name for p in tmp_path.iterdir()] == ["chunk_0000000.tsv.tmp"]


def test_text_write_failing_before_the_rename_leaves_no_file(tmp_path: Path) -> None:
    with (
        patch("src.pipeline.atomic_write.os.fsync", side_effect=OSError("killed")),
        pytest.raises(OSError, match="killed"),
    ):
        write_text_atomically("{}", tmp_path / "extraction_predicted.json")

    assert not (tmp_path / "extraction_predicted.json").exists()
