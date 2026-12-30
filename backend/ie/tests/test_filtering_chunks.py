"""BioBERT chunk files are crash-safe: a chunk killed mid-write leaves no
<start>.tsv — nothing aggregate.py's ``*.tsv`` glob or the skip check would
take for a scored chunk — so a resumed run scores it again."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any
from unittest.mock import MagicMock

import pandas as pd
from src.pipeline.filtering.runner import run_biobert_filter

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

    import pytest


def test_chunk_killed_mid_write_is_scored_again_on_rerun(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    killed_while_writing: Callable[[str], Any],
) -> None:
    model = MagicMock()
    model.infer.side_effect = lambda sentences: [0.999] * len(sentences)
    monkeypatch.setattr(
        "src.pipeline.filtering.runner.BioBERTRunner", MagicMock(return_value=model)
    )
    input_path = tmp_path / "sentence_filtering_input.tsv"
    pd.DataFrame({"pmcid": ["PMC1", "PMC2"], "sentence": ["s1", "s2"]}).to_csv(
        input_path, sep="\t", index=False
    )
    save_dir = tmp_path / "sentence_filtering"

    def score() -> None:
        run_biobert_filter(
            input_file_path=str(input_path),
            save_file_path=str(save_dir),
            model_dir="fake/",
            chunk_size=1,
        )

    with killed_while_writing("0000001"):
        score()

    assert [p.name for p in save_dir.glob("*.tsv")] == ["0000000.tsv"]

    model.infer.reset_mock()
    score()

    model.infer.assert_called_once_with(["s2"])
    second = pd.read_csv(save_dir / "0000001.tsv", sep="\t")
    assert second.to_dict("records") == [
        {"pmcid": "PMC2", "sentence": "s2", "answer": 0.999}
    ]
    assert list(save_dir.glob("*.tmp")) == []
