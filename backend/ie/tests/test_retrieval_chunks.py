"""Retrieval chunk files are crash-safe: a chunk killed mid-write leaves no
result_<i>.tsv, so a resumed run retrieves it again instead of skipping it."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

import pandas as pd
from src.pipeline.retrieval.sentence_retrieval import retrieve_sentences

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

    import pytest


def _write_article(bioc_dir: Path, pmcid: str) -> None:
    passage = {
        "infons": {"section_type": "ABSTRACT", "type": "paragraph"},
        "text": f"Cocoa from study {pmcid} is rich in catechin and epicatechin.",
    }
    article = {"documents": [{"id": pmcid, "passages": [passage]}]}
    (bioc_dir / f"{pmcid}.xml").write_text(json.dumps(article))


def _retrieve(tmp_path: Path) -> None:
    retrieve_sentences(
        query_uid_filepath=str(tmp_path / "query_uid.tsv"),
        filepath_bioc_pmc=str(tmp_path / "bioc"),
        filepath_food_names=str(tmp_path / "foods.tsv"),
        filtered_sentences_filepath=str(tmp_path / "out" / "result_{i}.tsv"),
    )


def test_chunk_killed_mid_write_is_retrieved_again_on_rerun(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    killed_while_writing: Callable[[str], Any],
) -> None:
    monkeypatch.setattr(
        "src.pipeline.retrieval.sentence_retrieval.DEFAULT_CHUNK_SIZE", 1
    )
    (tmp_path / "bioc").mkdir()
    (tmp_path / "out").mkdir()
    for pmcid in ("PMC100", "PMC200"):
        _write_article(tmp_path / "bioc", pmcid)
    pd.DataFrame(
        {
            "pmid": ["1", "2"],
            "pmcid": ["PMC100", "PMC200"],
            "queries": ["['cocoa']"] * 2,
        }
    ).to_csv(tmp_path / "query_uid.tsv", sep="\t", index=False)
    pd.DataFrame({"query": ["cocoa"], "translation": ["['cocoa']"]}).to_csv(
        tmp_path / "foods.tsv", sep="\t", index=False
    )

    with killed_while_writing("result_1"):
        _retrieve(tmp_path)

    assert [p.name for p in (tmp_path / "out").glob("result_*.tsv")] == ["result_0.tsv"]

    _retrieve(tmp_path)

    merged = pd.read_csv(tmp_path / "out" / "sentence_filtering_input.tsv", sep="\t")
    assert sorted(merged["pmcid"].unique()) == ["PMC100", "PMC200"]
    assert list((tmp_path / "out").glob("*.tmp")) == []
