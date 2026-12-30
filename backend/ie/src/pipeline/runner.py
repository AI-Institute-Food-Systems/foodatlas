"""IE pipeline runner — executes stages sequentially."""

from __future__ import annotations

import json
import logging
import re
import shutil
import subprocess
import time
from pathlib import Path
from typing import TYPE_CHECKING

from .extraction.parse_predictions import (
    aggregate_batch_predictions,
    tsv_to_json,
)
from .extraction.runner import run_extraction
from .filtering.aggregate import aggregate_food_chem_sentences
from .filtering.runner import run_biobert_filter
from .retrieval.runner import run_retrieval
from .search.runner import run_search
from .stages import ALL_STAGES, IEStage

if TYPE_CHECKING:
    from ..models.settings import IESettings

log = logging.getLogger(__name__)


class IERunner:
    """Execute IE pipeline stages in order."""

    _DATE_RE = re.compile(r"^\d{4}_\d{2}_\d{2}$")
    _STAGING_RE = re.compile(r"^_\d{4}_\d{2}_\d{2}$")

    def __init__(self, settings: IESettings) -> None:
        self._s = settings
        self._pipeline_dir = Path.cwd()

    @property
    def _corpus_dir(self) -> Path:
        return self._pipeline_dir / "outputs" / "corpus"

    @property
    def _search_base(self) -> Path:
        return self._pipeline_dir / "outputs" / "search"

    @property
    def _retrieval_base(self) -> Path:
        return self._pipeline_dir / "outputs" / "retrieval"

    @property
    def _filtering_base(self) -> Path:
        return self._pipeline_dir / "outputs" / "filtering"

    @property
    def _extraction_dir(self) -> Path:
        return self._pipeline_dir / "outputs" / "extraction"

    def _run_date(self) -> str:
        """Determine the run date from an explicit setting or existing state.

        Priority:
        1. Explicit ``date`` in settings
        2. Existing search staging dir (``_YYYY_MM_DD``)
        3. Latest completed search dir (``YYYY_MM_DD``)
        4. Today's date (UTC)
        """
        if self._s.date:
            return self._s.date

        # Check for staging dir
        staging = self._find_staging()
        if staging:
            return staging.name.lstrip("_")

        # Check for latest completed search dir
        latest = self._latest_completed_search()
        if latest:
            return latest

        return self._s.resolved_date

    def _find_staging(self) -> Path | None:
        """Find an existing search staging dir, if any."""
        base = self._search_base
        if not base.is_dir():
            return None
        existing = sorted(
            d for d in base.iterdir() if d.is_dir() and self._STAGING_RE.match(d.name)
        )
        if len(existing) > 1:
            names = [d.name for d in existing]
            msg = f"Multiple staging dirs found: {names} — resolve manually"
            raise RuntimeError(msg)
        return existing[0] if existing else None

    def _latest_completed_search(self) -> str | None:
        """Find the most recent completed YYYY_MM_DD search folder."""
        base = self._search_base
        if not base.is_dir():
            return None
        dates = sorted(
            d.name
            for d in base.iterdir()
            if d.is_dir()
            and self._DATE_RE.match(d.name)
            and (d / "query_uid_results.tsv").exists()
        )
        return dates[-1] if dates else None

    def run(self, stages: list[IEStage] | None = None) -> None:
        """Run the given stages (or all if None)."""
        to_run = stages or ALL_STAGES
        stage_names = [s.name for s in to_run]
        log.info("IE pipeline starting — stages: %s", stage_names)

        start = time.time()
        for stage in to_run:
            t0 = time.time()
            log.info(">> [START] %s", stage.name)
            self._run_stage(stage)
            log.info(">> [DONE]  %s (%.1fs)", stage.name, time.time() - t0)

        log.info("IE pipeline complete (%.1fs)", time.time() - start)

    def _run_stage(self, stage: IEStage) -> None:
        dispatch = {
            IEStage.SEARCH: self._run_search,
            IEStage.RETRIEVAL: self._run_retrieval,
            IEStage.FILTERING: self._run_filtering,
            IEStage.EXTRACTION: self._run_extraction,
        }
        dispatch[stage]()

    def _refresh_pmc_ids_csv(self) -> None:
        """Wget + gunzip NCBI's PMC-ids.csv unless already refreshed today.

        NCBI regenerates this file daily; re-downloading within the same day
        wastes bandwidth (~700 MB compressed) and time.
        """
        ncbi_dir = self._corpus_dir / "NCBI"
        csv_path = ncbi_dir / "PMC-ids.csv"
        if csv_path.exists():
            age_hours = (time.time() - csv_path.stat().st_mtime) / 3600
            if age_hours < 24:
                log.info(
                    "PMC-ids.csv is %.1fh old — skipping refresh",
                    age_hours,
                )
                return

        if ncbi_dir.exists():
            shutil.rmtree(ncbi_dir)
        ncbi_dir.mkdir(parents=True)

        subprocess.run(
            [
                "wget",
                "https://ftp.ncbi.nlm.nih.gov/pub/pmc/PMC-ids.csv.gz",
                "-P",
                str(ncbi_dir),
            ],
            check=True,
            timeout=7200,
        )
        subprocess.run(
            ["gunzip", "-f", str(ncbi_dir / "PMC-ids.csv.gz")],
            check=True,
            timeout=600,
        )

    def _run_search(self) -> None:
        """Search PubMed/PMC and fetch missing BioC articles on demand.

        Work is staged at ``_YYYY_MM_DD`` and renamed to ``YYYY_MM_DD`` on
        success; an aborted run resumes from the staging dir next invocation.
        """
        s = self._s
        self._refresh_pmc_ids_csv()

        run_date = self._run_date()
        staging = self._find_staging() or (self._search_base / f"_{run_date}")
        final = self._search_base / run_date

        if final.exists():
            msg = f"Finalized run dir already exists: {final}"
            raise FileExistsError(msg)

        staging.mkdir(parents=True, exist_ok=True)

        # IE_MIN_DATE forces the search window's start (for catch-up re-runs);
        # otherwise run_search auto-derives it from the latest run folder.
        # IE_MAX_DATE caps the end, so a run dated X can exclude anything
        # published after X instead of sweeping up to _MAX_DATE.
        min_date = s.min_date.replace("-", "/").replace("_", "/") or None
        max_date = s.max_date.replace("-", "/").replace("_", "/") or None

        run_search(
            query=s.food_terms,
            query_uid_results_filepath=str(staging / "query_uid_results.tsv"),
            filepath_bioc_pmc=s.bioc_pmc_dir,
            output_base_dir=str(self._search_base),
            current_date=run_date,
            min_date=min_date,
            max_date=max_date,
            extraction_base_dir=str(self._extraction_dir),
        )

        staging.rename(final)
        log.info("Promoted staging dir %s -> %s", staging, final)

    def _run_retrieval(self) -> None:
        """Extract food-chemical sentences from the local BioC cache."""
        s = self._s
        run_date = self._run_date()
        search_dir = self._search_base / run_date
        retrieval_dir = self._retrieval_base / run_date

        if not search_dir.exists():
            msg = f"Search results not found: {search_dir}"
            raise FileNotFoundError(msg)

        retrieval_dir.mkdir(parents=True, exist_ok=True)

        run_retrieval(
            query_uid_results_filepath=str(search_dir / "query_uid_results.tsv"),
            filtered_sentences_filepath=str(retrieval_dir / "result_{i}.tsv"),
            filepath_bioc_pmc=s.bioc_pmc_dir,
            filepath_food_names=s.translated_food_terms,
        )

    def _run_filtering(self) -> None:
        """Run BioBERT sentence filtering and aggregate results."""
        s = self._s
        bf = s.pipeline.biobert_filter
        run_date = self._run_date()
        retrieval_dir = self._retrieval_base / run_date
        filter_dir = self._filtering_base / run_date

        if not retrieval_dir.exists():
            msg = f"Retrieval results not found: {retrieval_dir}"
            raise FileNotFoundError(msg)

        (filter_dir / "sentence_filtering").mkdir(parents=True, exist_ok=True)
        (filter_dir / "filtered_sentences").mkdir(parents=True, exist_ok=True)

        run_biobert_filter(
            input_file_path=str(retrieval_dir / "sentence_filtering_input.tsv"),
            save_file_path=str(filter_dir / "sentence_filtering"),
            model_dir=s.biobert_model_dir,
            sentence_col=bf.sentence_col,
            chunk_size=bf.chunk_size,
            batch_size=bf.batch_size,
        )

        aggregate_food_chem_sentences(
            input_dir=str(filter_dir / "sentence_filtering"),
            aggregated_path=str(
                filter_dir / "filtered_sentences" / "filtered_sentence_aggregated.tsv"
            ),
            ie_input_path=str(
                filter_dir / "filtered_sentences" / "information_extraction_input.tsv"
            ),
            reference_dir=str(self._extraction_dir),
            threshold=s.threshold,
        )

    def _run_extraction(self) -> None:
        """Run LLM extraction; run_info.json goes before the .json marking it done."""
        s = self._s
        ex = s.pipeline.extraction
        run_date = self._run_date()
        filter_dir = self._filtering_base / run_date

        if not filter_dir.exists():
            msg = f"Filtering results not found: {filter_dir}"
            raise FileNotFoundError(msg)

        extract_dir = self._extraction_dir / run_date
        extract_dir.mkdir(parents=True, exist_ok=True)
        batch_dir = extract_dir / "prediction_batch"

        run_extraction(
            input_path=str(
                filter_dir / "filtered_sentences" / "information_extraction_input.tsv"
            ),
            output_dir=str(batch_dir),
            model=s.model,
            system_prompt_path=ex.system_prompt,
            user_prompt_path=ex.user_prompt,
            temperature=ex.temperature,
            max_new_tokens=ex.max_new_tokens,
        )

        output_tsv = extract_dir / "extraction_predicted.tsv"
        aggregate_batch_predictions(
            batch_input_path=str(batch_dir / "batch_input.tsv"),
            results_dir=str(batch_dir),
            output_path=str(output_tsv),
        )

        run_info = {"model": s.model, "date": run_date}
        (extract_dir / "run_info.json").write_text(
            json.dumps(run_info, indent=2) + "\n"
        )
        log.info("Wrote run_info.json: %s", run_info)
        tsv_to_json(str(output_tsv))
