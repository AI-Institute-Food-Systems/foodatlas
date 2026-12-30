"""A real Postgres, for testing query predicates by executing them.

Every other test in this suite hands the repositories an ``AsyncMock``
session. That is fine for route wiring and for pure Python, and useless
for the thing that actually broke: a WHERE clause that is syntactically
valid, executes without error, and selects the wrong rows.

`test_composition_sources.py` closed that hole for the composition source
filter using an in-memory SQLite table. SQLite gets you as far as
``IS NOT NULL`` and boolean precedence. It cannot run
``EXISTS (SELECT 1 FROM jsonb_array_elements(measurements) m WHERE
m->>'evidence_type' = ANY(:ets))``, and it has no ``text[]`` so it cannot
run the ``&&`` array-overlap the category filter uses — which is most of
the bioactivity filter surface. Those need the real engine.

So: one throwaway Postgres container per test session, the handful of
materialized views the filter code reads, and a fixture small enough to
enumerate by hand. Tests then call the *production* repository functions
and compare their output to a Python oracle over the same fixture.

Skipping: if Docker is not available the DB tests skip, so a laptop
without Docker running can still run the rest of the suite. CI sets
``REQUIRE_DB_TESTS=1``, which turns that skip into a hard failure —
otherwise the one suite that can catch this bug class would quietly stop
running and nobody would notice until the next incident.
"""

from __future__ import annotations

import os
import subprocess

# Columns the bioactivity filter code actually reads. Deliberately not the
# full production MV — a fixture you cannot hold in your head stops being
# an oracle and becomes a second implementation.
_CHEM_BIOACT_DDL = """
CREATE TABLE mv_chemical_bioactivity (
    id                    INTEGER,
    bioactivity_name      TEXT,
    bioactivity_foodatlas_id TEXT,
    chemical_name         TEXT,
    chemical_foodatlas_id TEXT,
    measurement_count     INTEGER,
    active_count          INTEGER DEFAULT 0,
    inactive_count        INTEGER DEFAULT 0,
    unspecified_count     INTEGER DEFAULT 0,
    inconclusive_count    INTEGER DEFAULT 0,
    experimental_count    INTEGER DEFAULT 0,
    predicted_count       INTEGER DEFAULT 0,
    n_foods               INTEGER DEFAULT 0,
    evidence_types        TEXT[] DEFAULT '{}',
    units                 TEXT[] DEFAULT '{}',
    assay_keys            TEXT[] DEFAULT '{}',
    assay_key_counts      JSONB DEFAULT '{}',
    measurements          JSONB
)
"""

_CHEM_ENTITIES_DDL = """
CREATE TABLE mv_chemical_entities (
    foodatlas_id            TEXT,
    common_name             TEXT,
    chemical_classification TEXT[],
    external_ids            JSONB DEFAULT '{}',
    ambiguity_siblings      JSONB DEFAULT '[]'
)
"""

_FOOD_ENTITIES_DDL = """
CREATE TABLE mv_food_entities (
    foodatlas_id        TEXT,
    entity_type         TEXT,
    common_name         TEXT,
    scientific_name     TEXT,
    synonyms            TEXT[],
    external_ids        JSONB,
    food_classification TEXT[],
    ambiguity_siblings  JSONB
)
"""

_FOOD_COMPOSITION_DDL = """
CREATE TABLE mv_food_chemical_composition (
    id                      INTEGER,
    food_name               TEXT,
    food_foodatlas_id       TEXT,
    chemical_name           TEXT,
    chemical_foodatlas_id   TEXT,
    chemical_classification TEXT[],
    median_concentration    JSONB,
    fdc_evidences           JSONB,
    foodatlas_evidences     JSONB,
    ptfi_evidences          JSONB,
    dmd_evidences           JSONB
)
"""

# What the two correlation directions read. `evidences` carries the
# per-row citation list the grouping merges; `ambiguity_siblings` on the
# chemical entities table above is what the disease page's scalar
# subquery joins to.
_CHEM_DISEASE_CORRELATION_DDL = """
CREATE TABLE mv_chemical_disease_correlation (
    id                           INTEGER,
    chemical_name                TEXT,
    chemical_foodatlas_id        TEXT,
    relationship_id              TEXT,
    disease_name                 TEXT,
    disease_foodatlas_id         TEXT,
    source_chemical_name         TEXT DEFAULT '',
    source_chemical_foodatlas_id TEXT DEFAULT '',
    sources                      TEXT[] DEFAULT '{}',
    evidences                    JSONB DEFAULT '[]',
    evidence_count               INTEGER DEFAULT 0
)
"""

# The composition path resolves per-attestation trust scores before it
# can decide which rows survive, so the table has to exist even when a
# test has no low-trust data — an empty table means "nothing is
# low-trust", which is the default state we want most fixtures in.
_TRUST_SIGNALS_DDL = """
CREATE TABLE base_trust_signals (
    attestation_id TEXT,
    signal_kind    TEXT,
    score          NUMERIC,
    reason         TEXT NOT NULL DEFAULT '',
    created_at     TIMESTAMP DEFAULT NOW()
)
"""

_FOOD_BIOACT_DDL = """
CREATE TABLE mv_food_bioactivity (
    id                       INTEGER,
    food_name                TEXT,
    food_foodatlas_id        TEXT,
    bioactivity_name         TEXT,
    bioactivity_foodatlas_id TEXT,
    measurement_count        INTEGER,
    experimental_count       INTEGER DEFAULT 0,
    predicted_count          INTEGER DEFAULT 0,
    evidence_types           TEXT[] DEFAULT '{}',
    units                    TEXT[] DEFAULT '{}',
    assay_keys               TEXT[] DEFAULT '{}',
    assay_key_counts         JSONB DEFAULT '{}',
    measurements             JSONB
)
"""

# The per-row "N assays" count reads every measurement of a pair from
# these two, not the MV's 25-row sample.
_TRIPLETS_DDL = """
CREATE TABLE base_triplets (
    head_id         TEXT,
    relationship_id TEXT,
    tail_id         TEXT,
    attestation_ids TEXT[] DEFAULT '{}'
)
"""

_ATTESTATIONS_BIOACT_DDL = """
CREATE TABLE base_attestations_bioactivity (
    bioactivity_metadata_id   TEXT,
    source_assay_id           TEXT DEFAULT '',
    reported_activity_outcome TEXT DEFAULT '',
    evidence_endpoint_type    TEXT DEFAULT '',
    evidence_relation         TEXT DEFAULT '',
    potency_value             DOUBLE PRECISION,
    potency_unit              TEXT DEFAULT '',
    evidence_source           TEXT DEFAULT '',
    evidence_type             TEXT DEFAULT '',
    exhibit_type              TEXT DEFAULT '',
    efficacy_zeroactivity     DOUBLE PRECISION,
    efficacy_infiniteactivity DOUBLE PRECISION,
    efficacy_logac50_value    DOUBLE PRECISION,
    efficacy_hillslope        DOUBLE PRECISION,
    evidence_fit_r2           DOUBLE PRECISION,
    evidence_fit_curveclass   TEXT DEFAULT ''
)
"""

# The food page's inferred-bioactivity rows LEFT JOIN this; empty is fine.
_FOOD_CHEM_EFFICACY_DDL = """
CREATE TABLE mv_food_chemical_efficacy (
    food_name                TEXT,
    chemical_foodatlas_id    TEXT,
    bioactivity_foodatlas_id TEXT,
    efficacy_fraction        DOUBLE PRECISION,
    conc_vs_ac50             TEXT DEFAULT '',
    dose_over_ac50_log       DOUBLE PRECISION,
    n_curves                 INTEGER,
    conc_quality_flag        TEXT DEFAULT ''
)
"""

# The Health tab's assay-inferred table: pairs, their per-activity grain, and
# the target-label lookup.
_CHEM_DISEASE_BIOACT_DDL = """
CREATE TABLE mv_chemical_disease_bioactivity (
    chemical_name         TEXT,
    chemical_foodatlas_id TEXT,
    disease_name          TEXT,
    disease_foodatlas_id  TEXT,
    n_assays              INTEGER DEFAULT 0,
    n_active_measurements INTEGER DEFAULT 0,
    relationships         TEXT[] DEFAULT '{}',
    target_genes          TEXT[] DEFAULT '{}',
    assays                TEXT[] DEFAULT '{}',
    literature_directions TEXT[] DEFAULT '{}',
    assay_groups          JSONB DEFAULT '[]'
)
"""

_DISEASE_BIOACT_DDL = """
CREATE TABLE mv_disease_bioactivity (
    disease_name             TEXT,
    disease_foodatlas_id     TEXT,
    bioactivity_name         TEXT,
    bioactivity_foodatlas_id TEXT,
    chemical_name            TEXT,
    chemical_foodatlas_id    TEXT
)
"""

_TARGET_LABELS_DDL = """
CREATE TABLE mv_assay_target_labels (
    gene_id TEXT,
    label   TEXT DEFAULT ''
)
"""

DDL: tuple[str, ...] = (
    _CHEM_BIOACT_DDL,
    _FOOD_BIOACT_DDL,
    _TRIPLETS_DDL,
    _ATTESTATIONS_BIOACT_DDL,
    _FOOD_CHEM_EFFICACY_DDL,
    _CHEM_DISEASE_BIOACT_DDL,
    _DISEASE_BIOACT_DDL,
    _TARGET_LABELS_DDL,
    _CHEM_ENTITIES_DDL,
    _FOOD_ENTITIES_DDL,
    _FOOD_COMPOSITION_DDL,
    _CHEM_DISEASE_CORRELATION_DDL,
    _TRUST_SIGNALS_DDL,
)

# Which of the above mirror a table owned by backend/db. `base_trust_signals`
# lives on a separate TrustBase and is excluded — see test_schema_drift.
MIRRORED_TABLES: tuple[str, ...] = (
    "mv_chemical_bioactivity",
    "mv_food_bioactivity",
    "base_triplets",
    "base_attestations_bioactivity",
    "mv_food_chemical_efficacy",
    "mv_chemical_disease_bioactivity",
    "mv_disease_bioactivity",
    "mv_assay_target_labels",
    "mv_chemical_entities",
    "mv_food_entities",
    "mv_food_chemical_composition",
    "mv_chemical_disease_correlation",
)


def docker_unavailable() -> str:
    """Reason to skip, or "" when the DB tests can run.

    Shells out rather than using the docker SDK. `docker.from_env()`
    opens its HTTP socket before it can fail, and leaves it unclosed on
    failure — this suite runs with `filterwarnings = ["error"]`, so that
    leak surfaced as a ResourceWarning-turned-ERROR at the teardown of an
    unrelated test. A subprocess has no in-process socket to leak.

    Returns a reason rather than raising so the caller can decide between
    skipping (developer laptop) and failing (CI).
    """
    try:
        proc = subprocess.run(
            ["docker", "info", "--format", "{{.ServerVersion}}"],
            capture_output=True,
            timeout=20,
            check=False,
        )
    except FileNotFoundError:
        return "docker CLI not installed"
    except subprocess.TimeoutExpired:
        return "docker daemon did not respond within 20s"
    if proc.returncode != 0:
        return "docker daemon unreachable"
    return ""


def require_db_tests() -> bool:
    """True when a missing Docker must fail rather than skip.

    Set in CI. Without it, a broken Docker layer in the pipeline would
    silently reduce this suite to zero tests and still report green.
    """
    return os.environ.get("REQUIRE_DB_TESTS", "").lower() in {"1", "true", "yes"}
