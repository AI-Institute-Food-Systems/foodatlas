"""Post-release contract check against the live API.

Run by cd.yml after every deploy, and by hand:
    API_URL=https://api.foodatlas.ai API_KEY=... python3 scripts/prod_smoke.py

Tests prove the code; this proves the deployed code against the deployed
data. Each check is one of the filter-consistency rules:

- a sidebar facet count equals the table total after picking that value;
- a row's "N assays" button equals what its modal lists under the filters;
- the "N assays" column sorts by the numbers on the buttons;
- Direction buckets (Improves, Mixed, Worsens) sum to All;
- a composition row's data points equal its evidence modal's extractions.

Standard library only, so CI needs no install step. Exits 1 on any failure.
"""

from __future__ import annotations

import json
import os
import sys
import urllib.parse
import urllib.request

API = os.environ.get("API_URL", "https://api.foodatlas.ai").rstrip("/")
KEY = os.environ["API_KEY"]

# The API's unit hotfix folds these aliases; the modal shows folded units.
ALIAS = {
    "um": "uM", "µm": "uM", "μm": "uM", "micromolar": "uM", "microm": "uM",
    "ug/ml": "ug/mL", "ug.ml-1": "ug/mL", "ug ml-1": "ug/mL",
}  # fmt: skip

failures: list[str] = []


def get(path: str, **query: object) -> dict:
    url = f"{API}{path}?{urllib.parse.urlencode(query)}"
    req = urllib.request.Request(url, headers={"Authorization": f"Bearer {KEY}"})
    with urllib.request.urlopen(req, timeout=120) as resp:
        data: dict = json.load(resp)
    return data


def check(ok: bool, label: str) -> None:
    print(("  ok    " if ok else "  FAIL  ") + label)
    if not ok:
        failures.append(label)


def norm_unit(unit: str | None) -> str:
    s = (unit or "").strip()
    if not s or s.upper() == "NONE":
        return "None"
    return ALIAS.get(s.lower(), s)


def kind(source: str | None) -> str:
    s = (source or "").lower()
    if s.startswith("exp"):
        return "experimental"
    return "predicted" if s.startswith(("pred", "comp")) else ""


def matches(m: dict, f: dict) -> bool:
    """The modal's filter rule for one measurement."""
    et = (m.get("evidence_type") or "").strip()
    unit = norm_unit(m.get("unit"))
    sk = kind(m.get("evidence_source"))
    return (
        f.get("filter_evidence_type", et) == et
        and f.get("filter_unit", unit) == unit
        and f.get("filter_source_kind", sk) == sk
    )


def bioactivity(name: str) -> None:
    """Facets, buttons, modal totals and sort on one bioactivity's chemicals."""
    direction = "bioactivity-chemicals"
    anchor = get("/bioactivity/metadata", common_name=name)["data"][0]["id"]
    ets = get("/bioactivity/evidence_types", common_name=name, direction=direction)
    units = get("/bioactivity/endpoints", common_name=name, direction=direction)
    cases = [{}]
    cases += [{"filter_evidence_type": d["evidence_type"]} for d in ets["data"][:2]]
    cases += [{"filter_unit": d["unit"]} for d in units["data"][:2]]
    if ets["data"] and units["data"]:
        cases.append(
            {
                "filter_evidence_type": ets["data"][0]["evidence_type"],
                "filter_unit": units["data"][0]["unit"],
                "filter_source_kind": "experimental",
            }
        )
    for f in cases:
        label = f"{name} {f or 'unfiltered'}"
        page = get(
            "/bioactivity/chemicals",
            common_name=name,
            rows_per_page=10,
            sort_by="measurement_count",
            **f,
        )
        total = page["metadata"]["total_rows"]
        for facet, key, param in (
            ("/bioactivity/evidence_types", "evidence_type", "filter_evidence_type"),
            ("/bioactivity/endpoints", "unit", "filter_unit"),
        ):
            if param not in f:
                continue
            rest = {k: v for k, v in f.items() if k != param}
            counts = get(facet, common_name=name, direction=direction, **rest)
            by = {d[key]: d["count"] for d in counts["data"]}
            check(by.get(f[param]) == total, f"{label}: {key} facet == {total} rows")
        if "filter_source_kind" in f:
            rest = {k: v for k, v in f.items() if k != "filter_source_kind"}
            sk = get(
                "/bioactivity/source_kinds",
                common_name=name,
                direction=direction,
                **rest,
            )
            check(sk["data"]["experimental"] == total, f"{label}: source facet == rows")
        shown = [r["measurement_count"] for r in page["data"]]
        check(shown == sorted(shown, reverse=True), f"{label}: assays sort {shown}")
        for row in page["data"][:3]:
            ms = get(
                "/bioactivity/measurements",
                head_id=row["id"],
                tail_id=anchor,
                relationship="r6",
            )["data"]
            n = sum(1 for m in ms if matches(m, f))
            shown_n = row["measurement_count"]
            check(n == shown_n, f"{label}: {row['name']} button {shown_n} == modal {n}")


def directions(chemical: str) -> None:
    c = get("/chemical/correlation/direction-counts", common_name=chemical)
    parts = c["improves"] + c["worsens"] + c.get("mixed", 0)
    check(parts == c["both"], f"{chemical}: Direction {parts} == All {c['both']}")
    for relation, key in (("positive", "improves"), ("mixed", "mixed")):
        page = get("/chemical/correlation", common_name=chemical, relation=relation)
        rows = page["metadata"]["total_rows"]
        check(rows == c.get(key), f"{chemical}: {relation} rows {rows} == facet")


def composition(chemical: str) -> None:
    data = get("/chemical/composition", common_name=chemical)["data"]
    rows = (data["with_concentrations"] + data["without_concentrations"])[:3]
    for row in rows:
        parts = sum(row.get(f"{s}_count") or 0 for s in ("fdc", "foodatlas", "ptfi"))
        evs = get(
            "/chemical/composition-evidence",
            common_name=chemical,
            food_name=row["name"],
        )["data"]
        extractions = sum(len(ev.get("extraction") or []) for ev in evs)
        check(
            row["evidence_count"] == parts == extractions,
            f"{chemical}/{row['name']}: data points {row['evidence_count']} "
            f"== sources {parts} == modal {extractions}",
        )


def main() -> int:
    print(f"Contract smoke test against {API}")
    for name in ("anticancer", "antibacterial"):
        bioactivity(name)
    directions("quercetin")
    composition("quercetin")
    if failures:
        print(f"{len(failures)} check(s) failed")
        return 1
    print("All contract checks passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
