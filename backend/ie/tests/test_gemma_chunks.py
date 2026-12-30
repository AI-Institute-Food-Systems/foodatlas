"""Gemma chunk files are crash-safe: a chunk killed mid-write leaves nothing
that a resumed job would skip as finished. Uses a fake engine and a stand-in
``vllm`` module — vLLM is never loaded."""

from __future__ import annotations

import sys
from types import ModuleType, SimpleNamespace
from typing import TYPE_CHECKING, Any
from unittest.mock import patch

import pandas as pd
import pytest
from src.pipeline.extraction.gemma.runner import _process_chunks

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator
    from pathlib import Path

SENTENCES = ["s1", "s2", "s3", "s4"]


class _FakeEngine:
    def __init__(self) -> None:
        self.batches: list[list[str]] = []

    def chat(self, messages: list[list[dict]], sampling_params: Any) -> list[Any]:
        sentences = [pair[1]["content"] for pair in messages]
        self.batches.append(sentences)
        return [
            SimpleNamespace(outputs=[SimpleNamespace(text=f"food,chemical\n{s},x")])
            for s in sentences
        ]


@pytest.fixture(autouse=True)
def _fake_vllm() -> Iterator[None]:
    vllm = ModuleType("vllm")
    vllm.__dict__["SamplingParams"] = lambda **kwargs: kwargs
    with patch.dict(sys.modules, {"vllm": vllm}):
        yield


def _run(out_dir: Path) -> _FakeEngine:
    engine = _FakeEngine()
    df = pd.DataFrame({"pmcid": ["PMC1"] * 4, "sentence": SENTENCES})
    _process_chunks(df, engine, "sys", out_dir, 2, 16, 0.0)
    return engine


def _chunk_names(out_dir: Path) -> list[str]:
    return sorted(p.name for p in out_dir.glob("chunk_*.tsv"))


def test_chunk_killed_mid_write_is_redone_on_rerun(
    tmp_path: Path, killed_while_writing: Callable[[str], Any]
) -> None:
    with killed_while_writing("chunk_0000002"):
        _run(tmp_path)

    assert _chunk_names(tmp_path) == ["chunk_0000000.tsv"]

    rerun = _run(tmp_path)

    assert rerun.batches == [["s3", "s4"]]
    assert _chunk_names(tmp_path) == ["chunk_0000000.tsv", "chunk_0000002.tsv"]
    predicted = pd.read_csv(tmp_path / "extraction_predicted.tsv", sep="\t")
    assert predicted["sentence"].tolist() == SENTENCES
    assert list(tmp_path.glob("*.tmp")) == []


def test_leftover_temporary_file_is_not_taken_for_a_chunk(tmp_path: Path) -> None:
    (tmp_path / "chunk_0000000.tsv.tmp").write_text("pmcid\tsent")

    engine = _run(tmp_path)

    assert engine.batches == [["s1", "s2"], ["s3", "s4"]]
    predicted = pd.read_csv(tmp_path / "extraction_predicted.tsv", sep="\t")
    assert predicted["sentence"].tolist() == SENTENCES
    assert list(tmp_path.glob("*.tmp")) == []
