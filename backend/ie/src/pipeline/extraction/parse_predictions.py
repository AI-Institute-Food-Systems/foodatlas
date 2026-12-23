"""Step 5: Parse extraction TSV predictions into JSON format.

Can also aggregate OpenAI batch prediction results into the TSV format first.
"""

from __future__ import annotations

import argparse
import json
import logging
from pathlib import Path
from typing import Any

import pandas as pd

from ..atomic_write import write_text_atomically

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger(__name__)


def aggregate_batch_predictions(
    batch_input_path: str,
    results_dir: str,
    output_path: str,
) -> None:
    """Aggregate OpenAI batch JSONL results with the input TSV rows."""
    input_df = pd.read_csv(
        batch_input_path,
        sep="\t",
        dtype={"custom_id": str},
    )
    input_rows: dict[str, Any] = {
        str(row["custom_id"]): row for _, row in input_df.iterrows()
    }

    responses: dict[str, str] = {}
    results_path = Path(results_dir)
    result_files = sorted(results_path.glob("batch_*_results*.jsonl"))
    if not result_files:
        msg = f"No batch_*_results*.jsonl files found in {results_dir}"
        raise FileNotFoundError(msg)

    for fpath in result_files:
        with fpath.open(encoding="utf-8") as f:
            for raw_line in f:
                stripped = raw_line.strip()
                if not stripped:
                    continue
                obj = json.loads(stripped)
                custom_id = str(obj["custom_id"])
                content = obj["response"]["body"]["choices"][0]["message"]["content"]
                responses[custom_id] = content

    records: list[dict[str, object]] = []
    for custom_id in sorted(input_rows, key=int):
        row = input_rows[custom_id]
        pmcid_raw = str(row["pmcid"])
        pmcid = (
            int(pmcid_raw.removeprefix("PMC"))
            if pmcid_raw.startswith("PMC")
            else int(pmcid_raw)
        )
        records.append(
            {
                "pmcid": pmcid,
                "section": row["section"],
                "matched_query": row["matched_query"],
                "sentence": row["sentence"],
                "prob": row["answer"],
                "response": responses.get(custom_id, ""),
            }
        )

    out_df = pd.DataFrame(
        records,
        columns=[
            "pmcid",
            "section",
            "matched_query",
            "sentence",
            "prob",
            "response",
        ],
    )
    out_df.to_csv(output_path, sep="\t", index=False)
    log.info("Saved %d rows to %s", len(out_df), output_path)


def parse_response(response_str: str) -> list[list[str]]:
    """Parse a response into sorted [food, part, compound, qty] triplets."""
    triplets: list[list[str]] = []
    for raw_line in response_str.strip().splitlines():
        stripped = raw_line.strip().lstrip("(").rstrip(")")
        if not stripped:
            continue
        parts = [p.strip() for p in stripped.split(",", 3)]
        # The v3 (Gemma) prompt asks for CSV output with a `food,chemical,
        # concentration` header; that header line is not an extraction.
        if [p.lower() for p in parts[:3]] == ["food", "chemical", "concentration"]:
            continue
        while len(parts) < 4:
            parts.append("")
        triplets.append(parts)

    triplets.sort(key=lambda t: "(" + ", ".join(t) + ")")
    return triplets


def tsv_to_json(input_path: str) -> None:
    """Convert an extraction TSV to JSON, preserving all fields."""
    df = pd.read_csv(input_path, sep="\t")
    output: dict[str, dict[str, object]] = {}

    for i, row in df.iterrows():
        raw_response = str(row["response"])
        triplets = parse_response(raw_response)
        pmcid_raw = str(row["pmcid"])
        pmcid_int = (
            int(pmcid_raw.removeprefix("PMC"))
            if pmcid_raw.startswith("PMC")
            else int(pmcid_raw)
        )
        entry: dict[str, object] = {
            "pmcid": pmcid_int,
            "section": row.get("section", ""),
            "matched_query": row.get("matched_query", ""),
            "text": row["sentence"],
            "prob": _safe_float(row.get("prob")),
            "response": raw_response,
            "triplets": triplets,
        }
        output[str(i)] = entry

    # Atomic: this .json is the only proof the run finished, so a kill must
    # never leave a truncated one behind.
    output_path = input_path.replace(".tsv", ".json")
    write_text_atomically(
        json.dumps(output, indent=4, ensure_ascii=False), Path(output_path)
    )
    log.info("Saved %d entries to %s", len(output), output_path)


def _safe_float(val: object) -> float | None:
    """Convert to float, returning None for missing/NaN values."""
    if val is None or (isinstance(val, float) and pd.isna(val)):
        return None
    return float(val)  # type: ignore[arg-type]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description=(
            "Aggregate batch predictions and/or convert extraction TSV to JSON"
        ),
    )
    parser.add_argument(
        "--batch_input_path",
        type=str,
        default=None,
    )
    parser.add_argument(
        "--batch_results_dir",
        type=str,
        default=None,
    )
    parser.add_argument(
        "--output_tsv",
        type=str,
        default=None,
    )
    parser.add_argument(
        "--input_path",
        type=str,
        default=None,
    )

    args = parser.parse_args()

    if args.batch_input_path:
        if not args.batch_results_dir or not args.output_tsv:
            parser.error(
                "--batch_results_dir and --output_tsv required with --batch_input_path"
            )
        aggregate_batch_predictions(
            args.batch_input_path,
            args.batch_results_dir,
            args.output_tsv,
        )
        tsv_path = args.output_tsv
    else:
        if not args.input_path:
            parser.error("Either --batch_input_path or --input_path must be provided")
        tsv_path = args.input_path

    tsv_to_json(tsv_path)
