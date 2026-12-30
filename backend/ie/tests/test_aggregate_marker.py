"""aggregate.py: which past runs exclude papers from this week's IE input, and
the IE input file existing — complete — even when the week has nothing to
extract."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import pandas as pd
import pytest
from src.pipeline.filtering.aggregate import aggregate_food_chem_sentences

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

IE_HEADER = "pmcid\tsection\tmatched_query\tsentence\tanswer\n"

# Shaped like the live outputs/extraction/2026_06_03 file, which has no .tsv
# (keyed by row number, integer pmcid, bare NaN): real enough that reading it
# would exclude PMC300/PMC301, which the reference set must not do.
JSON_ONLY_RUN = """{
    "0": {"pmcid": 300, "section": NaN, "matched_query": NaN,
          "text": "Cocoa contains catechin.", "prob": null,
          "response": "food,chemical,concentration\\ncocoa,catechin,\\n",
          "triplets": [["cocoa", "catechin", "", ""]]},
    "1": {"pmcid": 301, "section": NaN, "matched_query": NaN,
          "text": "Tea contains caffeine.", "prob": null,
          "response": "food,chemical,concentration\\n", "triplets": []}
}"""


def _write_filtered_chunk(input_dir: Path, pmcids: list[str]) -> None:
    input_dir.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(
        {
            "pmcid": pmcids,
            "section": ["ABSTRACT"] * len(pmcids),
            "matched_query": ["cocoa"] * len(pmcids),
            "sentence": [f"sentence about {p}" for p in pmcids],
            "answer": [0.999] * len(pmcids),
        }
    ).to_csv(input_dir / "0000000.tsv", sep="\t", index=False)


def _write_extraction_tsv(run_dir: Path, pmcids: list[int]) -> None:
    run_dir.mkdir(parents=True, exist_ok=True)
    pd.DataFrame({"pmcid": pmcids, "response": ["x"] * len(pmcids)}).to_csv(
        run_dir / "extraction_predicted.tsv", sep="\t", index=False
    )


def _aggregate(tmp_path: Path, reference: Path) -> Path:
    ie_path = tmp_path / "filtered" / "information_extraction_input.tsv"
    aggregate_food_chem_sentences(
        str(tmp_path / "sentence_filtering"),
        str(tmp_path / "filtered" / "filtered_sentence_aggregated.tsv"),
        str(ie_path),
        str(reference),
        0.99,
    )
    return ie_path


def test_only_runs_with_both_json_and_tsv_exclude_their_papers(
    tmp_path: Path,
) -> None:
    """100: a Gemma job died half-way, leaving only a .tsv — still owed.
    200: finished run with both files — excluded, read from the .tsv.
    300/301: run that kept only the .json — not excluded, as before the
    marker; changing that is a separate data-selection decision.
    400: never extracted."""
    reference = tmp_path / "extraction"
    _write_extraction_tsv(reference / "2026_12_04", [100])
    _write_extraction_tsv(reference / "2026_11_27", [200])
    (reference / "2026_11_27" / "extraction_predicted.json").write_text("{}")
    (reference / "2026_06_03").mkdir(parents=True)
    (reference / "2026_06_03" / "extraction_predicted.json").write_text(JSON_ONLY_RUN)
    _write_filtered_chunk(
        tmp_path / "sentence_filtering",
        ["PMC100", "PMC200", "PMC300", "PMC301", "PMC400"],
    )

    ie = pd.read_csv(_aggregate(tmp_path, reference), sep="\t")

    assert ie["pmcid"].tolist() == ["PMC100", "PMC300", "PMC301", "PMC400"]


def test_finished_run_with_no_rows_contributes_nothing(tmp_path: Path) -> None:
    """An empty week's run: header-only .tsv beside an empty .json, or the
    empty .json alone."""
    reference = tmp_path / "extraction"
    _write_extraction_tsv(reference / "2026_12_11", [])
    (reference / "2026_12_11" / "extraction_predicted.json").write_text("{}")
    (reference / "2026_12_18").mkdir(parents=True)
    (reference / "2026_12_18" / "extraction_predicted.json").write_text("{}")
    _write_filtered_chunk(tmp_path / "sentence_filtering", ["PMC1"])

    ie = pd.read_csv(_aggregate(tmp_path, reference), sep="\t")

    assert ie["pmcid"].tolist() == ["PMC1"]


def test_no_filtered_chunks_still_writes_a_header_only_ie_input(
    tmp_path: Path,
) -> None:
    (tmp_path / "sentence_filtering").mkdir()
    reference = tmp_path / "extraction"
    _write_extraction_tsv(reference / "2026_11_27", [200])
    (reference / "2026_11_27" / "extraction_predicted.json").write_text("{}")

    ie_path = _aggregate(tmp_path, reference)

    assert ie_path.read_text() == IE_HEADER


def test_missing_filtering_dir_raises_and_writes_nothing(tmp_path: Path) -> None:
    """A missing directory is a misconfiguration, not an empty week."""
    with pytest.raises(FileNotFoundError, match="sentence_filtering"):
        _aggregate(tmp_path, tmp_path / "extraction")

    assert not (tmp_path / "filtered").exists()


def test_nothing_above_threshold_still_writes_a_header_only_ie_input(
    tmp_path: Path,
) -> None:
    _write_filtered_chunk(tmp_path / "sentence_filtering", ["PMC1"])
    chunk = tmp_path / "sentence_filtering" / "0000000.tsv"
    pd.read_csv(chunk, sep="\t").assign(answer=0.5).to_csv(chunk, sep="\t", index=False)

    ie_path = _aggregate(tmp_path, tmp_path / "extraction")

    assert ie_path.read_text() == IE_HEADER


def test_ie_input_killed_mid_write_is_not_left_behind(
    tmp_path: Path, killed_while_writing: Callable[[str], Any]
) -> None:
    """The driver reads the file's existence as "filtering finished"."""
    _write_filtered_chunk(tmp_path / "sentence_filtering", ["PMC1", "PMC2"])
    ie_path = tmp_path / "filtered" / "information_extraction_input.tsv"

    with killed_while_writing("information_extraction_input"):
        _aggregate(tmp_path, tmp_path / "extraction")

    assert not ie_path.exists()
