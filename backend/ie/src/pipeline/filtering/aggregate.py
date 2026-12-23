"""Step 3: Aggregate BioBERT sentence filtering results and deduplicate."""

from __future__ import annotations

import argparse
import logging
from pathlib import Path
from typing import Any

import pandas as pd

from ..atomic_write import write_tsv_atomically
from ..retrieval.sentence_retrieval import SENTENCE_COLUMNS
from ..search.pending_ledger import EXTRACTION_DONE_MARKER

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger(__name__)

# Retrieval's sentence_filtering_input.tsv columns plus BioBERT's score.
IE_INPUT_COLUMNS = [*SENTENCE_COLUMNS, "answer"]


def strip_pmc(series: Any) -> Any:
    """Normalise PMCIDs to bare integers (strip 'PMC' prefix).

    PMCIDs that aren't numeric (e.g. ``'unknown'`` for papers with no PMC id)
    become ``<NA>`` so callers can skip them instead of crashing.
    """
    stripped = series.astype(str).str.removeprefix("PMC")
    return pd.to_numeric(stripped, errors="coerce").astype("Int64")


def aggregate_food_chem_sentences(
    input_dir: str,
    aggregated_path: str,
    ie_input_path: str,
    reference_dir: str,
    threshold: float,
) -> None:
    """Aggregate filtered sentences and remove already-seen PMCIDs.

    Always writes *ie_input_path*, atomically and header-only when nothing is
    left: the driver takes its existence as proof that filtering finished, so
    it must never be missing for an empty week or truncated by a kill.
    """
    passed = load_passed_sentences(Path(input_dir), threshold)

    if passed.empty:
        log.info("No rows passed threshold %f", threshold)
    else:
        agg_path = Path(aggregated_path)
        agg_path.parent.mkdir(parents=True, exist_ok=True)
        passed.to_csv(aggregated_path, sep="\t", index=False)
        log.info(
            "Saved %d rows (threshold=%f) to %s",
            len(passed),
            threshold,
            aggregated_path,
        )

    reference_pmcids = load_reference_pmcids(Path(reference_dir))
    unseen = passed[~strip_pmc(passed["pmcid"]).isin(reference_pmcids)]
    ie_path = Path(ie_input_path)
    ie_path.parent.mkdir(parents=True, exist_ok=True)
    write_tsv_atomically(unseen, ie_path)
    log.info(
        "Saved %d new sentences (%d PMCIDs not shared with reference) to %s",
        len(unseen),
        unseen["pmcid"].nunique(),
        ie_input_path,
    )


def load_passed_sentences(input_dir: Path, threshold: float) -> pd.DataFrame:
    """BioBERT-scored sentences at or above *threshold* with a numeric PMCID;
    an empty frame with the IE input columns when *input_dir* has no chunks.

    A missing *input_dir* raises: that is a misconfiguration, whereas an
    existing one without chunks is a week with nothing to filter.
    """
    if not input_dir.is_dir():
        msg = f"Filtering output directory not found: {input_dir}"
        raise FileNotFoundError(msg)
    tsv_files = sorted(input_dir.glob("*.tsv"))
    if not tsv_files:
        log.info("No TSV files found in %s", input_dir)
        return pd.DataFrame(columns=IE_INPUT_COLUMNS)

    log.info("Found %d TSV files", len(tsv_files))
    all_sentences = pd.concat(
        [pd.read_csv(f, sep="\t") for f in tsv_files], ignore_index=True
    )
    passed = all_sentences[all_sentences["answer"] >= threshold]

    # Skip sentences whose PMCID isn't a real number (e.g. 'unknown' for papers
    # with no PMC id): they can't be attributed to a paper or deduplicated.
    pmcid = strip_pmc(passed["pmcid"])
    skipped = int(pmcid.isna().sum())
    if skipped:
        log.warning("Skipping %d sentence(s) with a non-numeric PMCID.", skipped)
        passed = passed[pmcid.notna()]
    return passed


def load_reference_pmcids(reference_dir: Path) -> set[int]:
    """PMCIDs from the ``extraction_predicted.tsv`` of every finished run under
    *reference_dir*.

    A run is finished only once its ``extraction_predicted.json`` exists. A
    ``.tsv`` alone may be what a Gemma job left behind when it died half-way;
    excluding those papers from later weeks would lose them for good. A run
    with only the ``.json`` contributes nothing, as it never did before:
    excluding its papers would change which historical papers are re-extracted.
    """
    ref_files = sorted(
        tsv
        for tsv in reference_dir.glob("*/extraction_predicted.tsv")
        if (tsv.parent / EXTRACTION_DONE_MARKER).is_file()
    )
    if not ref_files:
        log.info("No finished extraction runs in %s", reference_dir)
        return set()

    ref_frames = [
        pd.read_csv(f, sep="\t", usecols=["pmcid"], dtype=str) for f in ref_files
    ]
    pmcids = pd.concat(ref_frames, ignore_index=True)["pmcid"]
    reference_pmcids = set(strip_pmc(pmcids).dropna())
    log.info(
        "Loaded %d reference PMCIDs from %d finished run(s) in %s",
        len(reference_pmcids),
        len(ref_files),
        reference_dir,
    )
    return reference_pmcids


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description=(
            "Aggregate food-chemical sentences filtered by BioBERT probability"
        ),
    )
    parser.add_argument(
        "--input_dir",
        type=str,
        default="outputs/filtering/sentence_filtering",
    )
    parser.add_argument(
        "--aggregated_path",
        type=str,
        default=(
            "outputs/filtering/filtered_sentences/filtered_sentence_aggregated.tsv"
        ),
    )
    parser.add_argument(
        "--ie_input_path",
        type=str,
        default=(
            "outputs/filtering/filtered_sentences/information_extraction_input.tsv"
        ),
    )
    parser.add_argument(
        "--reference_dir",
        type=str,
        default="outputs/extraction",
    )
    parser.add_argument(
        "--threshold",
        type=float,
        default=0.99,
    )

    args = parser.parse_args()
    aggregate_food_chem_sentences(
        args.input_dir,
        args.aggregated_path,
        args.ie_input_path,
        args.reference_dir,
        args.threshold,
    )
