"""A run counts as extracted only once it has extraction_predicted.json.

The Gemma runner rewrites extraction_predicted.tsv after every chunk, so a job
that died half-way leaves a .tsv too. The ledger and its rebuild must keep
owing that run's articles instead of dropping them."""

from __future__ import annotations

import csv
import os
from datetime import datetime
from typing import TYPE_CHECKING

import pytest
from src.pipeline.search.pending_ledger import (
    LEDGER_NAME,
    PendingLedger,
    PendingRow,
    read_result_rows,
)
from src.pipeline.search.pending_rebuild import rebuild

if TYPE_CHECKING:
    from pathlib import Path

TODAY = "2026_10_26"
LAST_WEEK = "2026_10_19"
Q = "['cocoa']"
TSV = "extraction_predicted.tsv"
JSON = "extraction_predicted.json"

# (files in the run's extraction folder, whether the run counts as finished)
MARKER_CASES = [
    pytest.param([TSV], False, id="partial-tsv-only"),
    pytest.param([JSON], True, id="json-only"),
    pytest.param([TSV, JSON], True, id="tsv-and-json"),
]


def _leave_extraction_files(run_dir: Path, names: list[str]) -> None:
    run_dir.mkdir(parents=True, exist_ok=True)
    for name in names:
        (run_dir / name).write_text("{}" if name == JSON else "pmcid\tresponse\n")


def _write_results(path: Path, rows: list[tuple[str, str, str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as f:
        writer = csv.writer(f, delimiter="\t", lineterminator="\n")
        writer.writerow(["pmid", "pmcid", "queries"])
        writer.writerows(rows)


def _stamp(path: Path, year: int, month: int, day: int, hour: int) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.touch()
    moment = datetime(year, month, day, hour).timestamp()
    os.utime(path, (moment, moment))


@pytest.mark.parametrize(("files", "finished"), MARKER_CASES)
def test_ledger_drops_a_handed_row_only_once_the_run_has_the_json(
    tmp_path: Path, files: list[str], finished: bool
) -> None:
    extraction = tmp_path / "extraction"
    results = tmp_path / "search" / TODAY / "query_uid_results.tsv"
    ledger = PendingLedger(tmp_path / "search" / LEDGER_NAME)
    ledger.rows["PMC1"] = PendingRow("1", "PMC1", Q, LAST_WEEK, 0, LAST_WEEK, LAST_WEEK)
    _leave_extraction_files(extraction / LAST_WEEK, files)

    counts = ledger.begin_run(TODAY, results, set(), extraction)

    if finished:
        assert (counts["done"], counts["rehanded"]) == (1, 0)
        assert ledger.rows == {}
        assert read_result_rows(results) == []
    else:
        assert (counts["done"], counts["rehanded"]) == (0, 1)
        assert ledger.rows["PMC1"].handed_to == TODAY
        assert read_result_rows(results) == [("1", "PMC1", Q)]


@pytest.mark.parametrize(("files", "finished"), MARKER_CASES)
def test_rebuild_counts_an_article_extracted_only_if_its_run_has_the_json(
    tmp_path: Path, files: list[str], finished: bool
) -> None:
    """PMC1 was in the cache before the run's retrieval read it, so the run's
    marker alone decides whether it is still owed."""
    search, extraction = tmp_path / "search", tmp_path / "extraction"
    retrieval, bioc = tmp_path / "retrieval", tmp_path / "bioc"
    run = "2026_10_16"
    _write_results(search / run / "query_uid_results.tsv", [("1", "PMC1", Q)])
    _stamp(retrieval / run / "sentence_filtering_input.tsv", 2026, 10, 16, 7)
    _stamp(bioc / "PMC1.xml", 2026, 10, 16, 6)
    _leave_extraction_files(extraction / run, files)

    ledger = rebuild(search, extraction, retrieval, bioc, {"PMC1"}, TODAY)

    assert set(ledger.rows) == (set() if finished else {"PMC1"})
