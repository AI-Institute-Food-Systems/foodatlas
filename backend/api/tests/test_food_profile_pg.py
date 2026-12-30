"""The food profile cards, and the table that leaves the macronutrients out."""

import json

import pytest
import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession
from src.repositories.food import get_composition, get_composition_counts
from src.repositories.food_profile import get_profile

FOOD = "onion"


def _mg(value: float) -> dict:
    return {"value": value, "unit": "mg/100g"}


# (id, name, FDC nutrient ids, classes, source, mg/100g, trust score)
CHEMICALS: list[tuple] = [
    ("e1", "protein", [1003], [], "fdc", 1100.0, None),
    ("e2", "carbohydrate", [1005, 2039], ["carbohydrate"], "fdc", 9300.0, None),
    ("e3", "water", [1051], [], "fdc", 89000.0, None),
    ("e4", "magnesium, mg", [1090], [], "fdc", 10.0, None),
    ("e5", "iron(2+)", [1089], [], "foodatlas", 900.0, 0.1),
    ("e6", "zinc", [1095], [], "fdc", None, None),
    ("e7", "ascorbic acid", [1162], ["vitamin"], "fdc", 7.4, None),
    ("e8", "l-ascorbate", [1162], ["vitamin"], "foodatlas", 5.0, None),
    ("e9", "quercetin", None, ["flavonoid", "polyphenol"], "foodatlas", 20.0, None),
    ("e10", "kaempferol", None, ["flavonoid"], "foodatlas", None, None),
]


@pytest_asyncio.fixture()
async def onion(pg_session: AsyncSession) -> AsyncSession:
    for cid, name, fdc_ids, classes, source, value, score in CHEMICALS:
        extraction = {
            "attestation_id": f"at-{cid}",
            "converted_concentration": _mg(value) if value else None,
        }
        await pg_session.execute(
            text(
                "INSERT INTO mv_chemical_entities (foodatlas_id, common_name,"
                " chemical_classification, external_ids)"
                " VALUES (:i, :n, :c, CAST(:x AS JSONB))"
            ),
            {
                "i": cid,
                "n": name,
                "c": classes,
                "x": json.dumps({"fdc_nutrient": fdc_ids} if fdc_ids else {}),
            },
        )
        await pg_session.execute(
            text(
                "INSERT INTO mv_food_chemical_composition (food_name,"
                " food_foodatlas_id, chemical_name, chemical_foodatlas_id,"
                f" chemical_classification, median_concentration, {source}_evidences)"
                " VALUES (:f, 'f1', :n, :i, :c, CAST(:m AS JSONB), CAST(:e AS JSONB))"
            ),
            {
                "f": FOOD,
                "n": name,
                "i": cid,
                "c": classes,
                "m": json.dumps(_mg(value)) if value else None,
                "e": json.dumps([{"extraction": [extraction]}]),
            },
        )
        if score is not None:
            await pg_session.execute(
                text(
                    "INSERT INTO base_trust_signals (attestation_id, signal_kind,"
                    " score) VALUES (:a, 'llm_plausibility', :s)"
                ),
                {"a": f"at-{cid}", "s": score},
            )
    await pg_session.commit()
    return pg_session


async def _profile(session: AsyncSession, food: str = FOOD) -> dict:
    data = (await get_profile(session, food))["data"]
    assert isinstance(data, dict)
    return data


async def _table(session: AsyncSession, classes: str = "") -> set[str]:
    result = await get_composition(session, FOOD, filter_classification=classes)
    data = result["data"]
    assert isinstance(data, list)
    return {row["name"] for row in data}


@pytest.mark.asyncio
class TestProfile:
    async def test_every_macronutrient_is_listed_even_without_data(
        self, onion: AsyncSession
    ) -> None:
        macros = (await _profile(onion))["macronutrients"]
        assert [(m["label"], m["median_concentration"]) for m in macros] == [
            ("Protein", _mg(1100.0)),
            ("Carbohydrates", _mg(9300.0)),
            ("Lipids", None),
            ("Water", _mg(89000.0)),
        ]

    async def test_minerals_need_a_trusted_amount(self, onion: AsyncSession) -> None:
        # Iron is low-trust and zinc has no amount.
        (magnesium,) = (await _profile(onion))["minerals"]
        assert magnesium == {
            "label": "Magnesium",
            "id": "e4",
            "name": "magnesium, mg",
            "median_concentration": _mg(10.0),
        }

    async def test_shared_nutrient_id_prefers_the_fdc_measurement(
        self, onion: AsyncSession
    ) -> None:
        (vitamin_c,) = (await _profile(onion))["vitamins"]
        assert vitamin_c["name"] == "ascorbic acid"

    async def test_metabolite_counts_are_what_the_table_filter_returns(
        self, onion: AsyncSession
    ) -> None:
        metabolites = (await _profile(onion))["metabolites"]
        assert metabolites == [
            {"classification": "flavonoid", "count": 2},
            {"classification": "polyphenol", "count": 1},
        ]
        for m in metabolites:
            rows = await _table(onion, m["classification"])
            assert len(rows) == m["count"]

    async def test_unknown_food(self, onion: AsyncSession) -> None:
        data = await _profile(onion, "nothing")
        assert data["minerals"] == data["vitamins"] == data["metabolites"] == []


@pytest.mark.asyncio
class TestTableLeavesMacronutrientsOut:
    async def test_rows(self, onion: AsyncSession) -> None:
        assert await _table(onion) == {
            c[1] for c in CHEMICALS if c[0] not in {"e1", "e2", "e3", "e5"}
        }

    async def test_counts(self, onion: AsyncSession) -> None:
        data = (await get_composition_counts(onion, FOOD))["data"]
        assert isinstance(data, dict)
        assert "carbohydrate" not in data["classification_counts"]
        assert data["source_counts"]["fdc"] == 3
