"""A ``*.tsv.tmp`` left by a killed atomic write is never collected as data.

Each leftover below is a well-formed TSV carrying PMC999, so if any glob
picked it up, PMC999 would show up in the collected output."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING

import pandas as pd
from src.pipeline.extraction.gemma.runner import _aggregate
from src.pipeline.filtering.aggregate import aggregate_food_chem_sentences
from src.pipeline.retrieval.sentence_retrieval import retrieve_sentences

if TYPE_CHECKING:
    from pathlib import Path


def _sentences(pmcid: str, **extra: object) -> pd.DataFrame:
    row = {
        "pmcid": [pmcid],
        "section": ["ABSTRACT"],
        "matched_query": ["cocoa"],
        "sentence": [f"Cocoa from {pmcid} is rich in catechin."],
    }
    return pd.DataFrame(row | {k: [v] for k, v in extra.items()})


def _leave_tmp(path: Path, frame: pd.DataFrame) -> None:
    frame.to_csv(path, sep="\t", index=False)


def test_gemma_aggregate_ignores_leftover_chunk_tmp(tmp_path: Path) -> None:
    _sentences("PMC1", answer=0.999, response="r").to_csv(
        tmp_path / "chunk_0000000.tsv", sep="\t", index=False
    )
    _leave_tmp(
        tmp_path / "chunk_0000001.tsv.tmp",
        _sentences("PMC999", answer=0.999, response="r"),
    )

    predicted = pd.read_csv(_aggregate(tmp_path), sep="\t")

    assert predicted["pmcid"].tolist() == ["PMC1"]


def test_filtering_aggregate_ignores_leftover_chunk_tmp(tmp_path: Path) -> None:
    scored = tmp_path / "sentence_filtering"
    scored.mkdir()
    _sentences("PMC1", answer=0.999).to_csv(
        scored / "0000000.tsv", sep="\t", index=False
    )
    _leave_tmp(scored / "0010000.tsv.tmp", _sentences("PMC999", answer=0.999))
    ie_path = tmp_path / "information_extraction_input.tsv"

    aggregate_food_chem_sentences(
        str(scored),
        str(tmp_path / "aggregated.tsv"),
        str(ie_path),
        str(tmp_path / "extraction"),
        0.99,
    )

    assert pd.read_csv(ie_path, sep="\t")["pmcid"].tolist() == ["PMC1"]


def test_retrieval_merge_ignores_leftover_result_tmp(tmp_path: Path) -> None:
    bioc, out = tmp_path / "bioc", tmp_path / "out"
    bioc.mkdir()
    out.mkdir()
    passage = {
        "infons": {"section_type": "ABSTRACT", "type": "paragraph"},
        "text": "Cocoa is rich in polyphenols including catechin and epicatechin.",
    }
    (bioc / "PMC1.xml").write_text(
        json.dumps({"documents": [{"id": "PMC1", "passages": [passage]}]})
    )
    pd.DataFrame({"pmid": ["1"], "pmcid": ["PMC1"], "queries": ["['cocoa']"]}).to_csv(
        tmp_path / "query_uid.tsv", sep="\t", index=False
    )
    pd.DataFrame({"query": ["cocoa"], "translation": ["['cocoa']"]}).to_csv(
        tmp_path / "foods.tsv", sep="\t", index=False
    )
    _leave_tmp(out / "result_7.tsv.tmp", _sentences("PMC999"))

    retrieve_sentences(
        query_uid_filepath=str(tmp_path / "query_uid.tsv"),
        filepath_bioc_pmc=str(bioc),
        filepath_food_names=str(tmp_path / "foods.tsv"),
        filtered_sentences_filepath=str(out / "result_{i}.tsv"),
    )

    merged = pd.read_csv(out / "sentence_filtering_input.tsv", sep="\t")
    assert merged["pmcid"].unique().tolist() == ["PMC1"]
