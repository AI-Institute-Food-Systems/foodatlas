"""The four profile cards at the top of a food page."""

from collections import Counter

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from src.config import APISettings

from ._nutrients import (
    MACRO_FDC_IDS,
    MACRONUTRIENTS,
    MINERALS,
    VITAMINS,
    Nutrient,
)
from ._sources import COMPOSITION_SOURCES, any_source_sql
from .trust_filter import apply_trust_filter

_EVIDENCE_COLS = ", ".join(f"c.{s}_evidences" for s in COMPOSITION_SOURCES)


async def get_profile(session: AsyncSession, common_name: str) -> dict[str, object]:
    """Macronutrients, minerals, vitamins and metabolite class counts.

    Amounts and counts are those of ``/food/composition`` at its default
    filters, low-trust extractions left out, so a card never disagrees with
    the table under it.

    All four macronutrients are always listed, with ``None`` for one the food
    has no amount for; minerals and vitamins only when they have an amount,
    largest first.
    """
    result = await session.execute(
        text(
            "SELECT c.chemical_name AS name, c.chemical_foodatlas_id AS id, "
            "c.chemical_classification, c.median_concentration, "
            "e.external_ids->'fdc_nutrient' AS fdc_nutrient, " + _EVIDENCE_COLS + " "
            "FROM mv_food_chemical_composition c "
            "LEFT JOIN mv_chemical_entities e "
            "ON e.foodatlas_id = c.chemical_foodatlas_id "
            "WHERE c.food_name = :name AND " + any_source_sql() + " "
            "ORDER BY c.chemical_foodatlas_id"
        ),
        {"name": common_name},
    )
    rows = await apply_trust_filter(
        session,
        [dict(r._mapping) for r in result],
        mode="default",
        threshold=APISettings().trust_low_threshold,
    )

    by_fdc_id: dict[str, dict] = {}
    for row in rows:
        for fdc_id in _fdc_ids(row):
            current = by_fdc_id.get(fdc_id)
            if current is None or _rank(row) > _rank(current):
                by_fdc_id[fdc_id] = row

    macros = set(MACRO_FDC_IDS)
    classes = Counter(
        cls
        for row in rows
        if macros.isdisjoint(_fdc_ids(row))
        for cls in row["chemical_classification"] or []
        if cls != "vitamin"  # has its own card
    )
    return {
        "data": {
            "macronutrients": [_entry(n, by_fdc_id) for n in MACRONUTRIENTS],
            "minerals": _measured(MINERALS, by_fdc_id),
            "vitamins": _measured(VITAMINS, by_fdc_id),
            "metabolites": [
                {"classification": cls, "count": count}
                for cls, count in sorted(classes.items(), key=lambda c: (-c[1], c[0]))
            ],
        }
    }


def _fdc_ids(row: dict) -> set[str]:
    return {str(i) for i in row["fdc_nutrient"] or []}


def _rank(row: dict) -> tuple[bool, bool]:
    """Which row to show when several chemicals share one FDC nutrient id."""
    return row["median_concentration"] is not None, bool(row["fdc_evidences"])


def _entry(nutrient: Nutrient, by_fdc_id: dict[str, dict]) -> dict:
    row = by_fdc_id.get(nutrient.fdc_id)
    return {
        "label": nutrient.label,
        "id": row["id"] if row else None,
        "name": row["name"] if row else None,
        "median_concentration": row["median_concentration"] if row else None,
    }


def _measured(
    nutrients: tuple[Nutrient, ...], by_fdc_id: dict[str, dict]
) -> list[dict]:
    entries = [_entry(n, by_fdc_id) for n in nutrients]
    return sorted(
        (e for e in entries if e["median_concentration"] is not None),
        key=lambda e: e["median_concentration"]["value"],
        reverse=True,
    )
