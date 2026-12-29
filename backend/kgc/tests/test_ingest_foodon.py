"""Tests for the FoodOn ingest adapter."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pandas as pd
from src.pipeline.ingest.adapters.foodon import FoodOnAdapter

if TYPE_CHECKING:
    from pathlib import Path

_OBO = "http://purl.obolibrary.org/obo"


def test_foodon_drops_iri_synonyms(tmp_path: Path) -> None:
    foodon_dir = tmp_path / "FoodOn"
    foodon_dir.mkdir()
    onion = f"<{_OBO}/FOODON_1>"
    mint = f"<{_OBO}/FOODON_2>"
    parent = f"<{_OBO}/FOODON_0>"
    mint_text = f"corn mint (see {_OBO}/x)"
    pd.DataFrame(
        [
            (onion, parent, f"<{_OBO}/NCBITaxon_4679>", "taxon"),
            (onion, parent, "onion@en", "label"),
            (onion, parent, "bulb onion@en", "synonym (exact)"),
            (mint, parent, "<l-MeSer7>mint", "label"),
            (mint, parent, mint_text, "synonym"),
        ],
        columns=["?class", "?parent", "?label", "?type"],
    ).to_csv(foodon_dir / "foodon-synonyms.tsv", sep="\t", index=False)

    out_dir = tmp_path / "output"
    FoodOnAdapter().ingest(tmp_path, out_dir)

    nodes = pd.read_parquet(out_dir / "foodon_nodes.parquet").set_index("native_id")
    onion_row = nodes.loc[f"{_OBO}/FOODON_1"]
    assert list(onion_row["synonyms"]) == ["onion", "bulb onion"]
    assert list(onion_row["synonym_types"]) == ["label", "exact"]
    assert list(nodes.loc[f"{_OBO}/FOODON_2"]["synonyms"]) == [
        "<l-MeSer7>mint",
        mint_text,
    ]
    edges = pd.read_parquet(out_dir / "foodon_edges.parquet")
    assert set(edges["tail_native_id"]) == {f"{_OBO}/FOODON_0"}
