#!/usr/bin/env bash
# Build steps of run_weekly.sh (STARTED -> ... -> NOTES_DONE) and the loop
# that runs a week's steps. Sourced, never executed.
#
# Each step runs one stage and ends with advance_to; a failure exits with STATE
# unchanged. Never call a step from if / && / || / !, which turns off set -e
# inside it. Gemma functions run with set -e off by design (x=$(f), f && ...),
# so their status and output are checked explicitly.

# ---------------------------------------------------------------------------
# Step loop
# ---------------------------------------------------------------------------
mode_stop_state() {
    case "$MODE" in
        ie-only) echo GEMMA_DONE ;;
        build)   echo NOTES_DONE ;;
        *)       echo PUBLISHED ;;
    esac
}

# Evidence before S3_SYNCED is local and checked even when this mode stops
# here; the S3 check only when this mode publishes from S3_SYNCED.
continue_week() {
    local stop
    stop="$(mode_stop_state)"
    is_terminal "$STATE" && return 0
    if state_before "$STATE" S3_SYNCED || state_before "$STATE" "$stop"; then
        check_evidence
    fi
    if ! state_before "$STATE" "$stop"; then
        log "Week $RUN_DATE is at $STATE — nothing for this mode to do."
        return 0
    fi
    while ! is_terminal "$STATE" && state_before "$STATE" "$stop"; do
        run_step
    done
}

run_step() {
    local before="$STATE"
    if [[ "$MODE" == publish ]] && state_before "$STATE" NOTES_DONE; then
        die "Week $RUN_DATE is back at $STATE; --publish cannot build it — run without --publish."
    fi
    case "$STATE" in
        STARTED)      step_started ;;
        IE_DONE)      step_ie_done ;;
        GEMMA_QUEUED) step_gemma_queued ;;
        GEMMA_DONE)   step_gemma_done ;;
        KGC_DONE)     step_kgc_done ;;
        NOTES_DONE)   step_notes_done ;;
        S3_SYNCED)    step_s3_synced ;;
        RDS_LOADED)   step_rds_loaded ;;
        *)            die "internal error: no step for $STATE" ;;
    esac
    [[ "$STATE" != "$before" ]] || die "internal error: step $before did not change STATE"
}

# Pause between stages unless --no-prompt.
checkpoint() {
    [[ "$INTERACTIVE" == false ]] && return 0
    read_answer "Continue past $1? [y/N] "
    [[ "$ANSWER" =~ ^[Yy]$ ]] || { log "Aborted by user after $1."; exit 0; }
}

# Sets ANSWER. No answer at all (stdin closed) is a failed run, not a "no": a
# cron line that lost --no-prompt must reach the alert threshold.
read_answer() {
    ANSWER=""
    if ! read -rp "$1" ANSWER && [[ -z "$ANSWER" ]]; then
        die "no answer at the prompt (stdin closed) — unattended runs need --no-prompt"
    fi
}

# ---------------------------------------------------------------------------
# STARTED: IE search -> retrieval -> filter (uv)
# ---------------------------------------------------------------------------
step_started() {
    local extraction="$IE_DIR/outputs/extraction" stages="1:3" job st
    if gemma_extraction_done "$RUN_DATE"; then
        send_alert "week $RUN_DATE is at STARTED but its extraction is final; refusing to rebuild its input"
        die "$extraction/$RUN_DATE/extraction_predicted.json exists — fix the state file by hand."
    fi
    # Chunks left by an older input would be resumed against the new one —
    # unless a job is still writing them, which needs a human.
    if compgen -G "$extraction/$RUN_DATE/chunk_*.tsv" >/dev/null; then
        job="$(gemma_find_job "$RUN_DATE")" && st=0 || st=$?
        (( st == 0 )) || die "could not look up week $RUN_DATE's Gemma job (status $st)"
        if [[ -n "$job" ]]; then
            send_alert "Gemma job $job is running for week $RUN_DATE, which is back at STARTED without its input"
            die "Gemma job $job still runs for $RUN_DATE — left extraction/$RUN_DATE alone; resolve by hand."
        fi
        mkdir -p "$extraction/_stale"
        mv "$extraction/$RUN_DATE" "$extraction/_stale/$RUN_DATE.$(utc_stamp)"
        log "Moved unfinished extraction/$RUN_DATE aside to extraction/_stale/."
    fi
    move_staging_aside "$RUN_DATE"
    # The IE runner refuses to search into a finalized search folder.
    if [[ -d "$IE_DIR/outputs/search/$RUN_DATE" ]]; then
        stages="2:3"
    fi
    log "=== IE: search -> retrieval -> filter (date=$RUN_DATE, stages $stages) ==="
    cd "$IE_DIR"
    uv run python main.py run --stages "$stages" 2>&1 | tee -a "$LOG_DIR/ie.log"
    [[ -f "$(filtered_input)" ]] || die "IE finished without writing $(filtered_input)"
    advance_to IE_DONE
}

# ---------------------------------------------------------------------------
# IE_DONE / GEMMA_QUEUED: extraction by the Gemma SLURM job
# ---------------------------------------------------------------------------
step_ie_done() {
    local job sentences st
    if gemma_extraction_done "$RUN_DATE"; then
        log "Gemma extraction for $RUN_DATE is already done."
        advance_to GEMMA_DONE
        return 0
    fi
    # A run that died between submit and the state write left its job behind.
    job="$(gemma_find_job "$RUN_DATE")" && st=0 || st=$?
    (( st == 0 )) || die "could not look up week $RUN_DATE's Gemma job (status $st)"
    if [[ -n "$job" ]]; then
        [[ "$job" =~ ^[0-9]+$ ]] || die "gemma_find_job printed an invalid job ID"
        log "Week $RUN_DATE already has Gemma job $job in SLURM — attaching."
        GEMMA_JOB="$job"
        advance_to GEMMA_QUEUED
        return 0
    fi
    sentences="$(gemma_input_sentences "$RUN_DATE")" && st=0 || st=$?
    (( st == 0 )) || die "could not count the sentences in $(filtered_input) (status $st)"
    [[ "$sentences" =~ ^[0-9]+$ ]] || die "gemma_input_sentences printed an invalid count"
    if (( 10#$sentences == 0 )); then
        log "No new sentences this week — writing the empty extraction marker (no GPU needed)."
        gemma_write_empty_marker "$RUN_DATE" && st=0 || st=$?
        (( st == 0 )) || die "gemma_write_empty_marker failed (status $st)"
        advance_to NO_RELEASE
        return 0
    fi
    log "=== IE: Gemma 4 extraction via SLURM ($sentences sentences) ==="
    submit_gemma
    advance_to GEMMA_QUEUED
}

step_gemma_queued() {
    local job="$GEMMA_JOB" st rounds=0
    while :; do
        rounds=$((rounds + 1))
        (( rounds <= 3 )) || die "Gemma jobs keep ending without output — giving up for this run."
        gemma_job_active "$job" && st=0 || st=$?
        case "$st" in
            0) wait_for_gemma "$job" ;;
            1) ;;
            *) die "could not check Gemma job $job in SLURM (status $st)" ;;
        esac
        if gemma_extraction_done "$RUN_DATE"; then
            log "Gemma extraction complete (job $job)."
            advance_to GEMMA_DONE
            return 0
        fi
        attach_or_resubmit_gemma "$job"
        job="$GEMMA_JOB"
    done
}

wait_for_gemma() {
    local st
    log "Waiting for Gemma job $1..."
    gemma_wait "$1" && st=0 || st=$?
    case "$st" in
        0) ;;
        3) log "Gemma job $1 is still queued or running — leaving it; the next run re-attaches."
           exit 1 ;;
        *) die "waiting for Gemma job $1 failed (status $st)" ;;
    esac
}

# Job $1 ended without output. Wait on another job of the week if SLURM has
# one; otherwise resubmit, once per run (finished chunks are skipped).
attach_or_resubmit_gemma() {
    local job st
    job="$(gemma_find_job "$RUN_DATE")" && st=0 || st=$?
    (( st == 0 )) || die "could not look up week $RUN_DATE's Gemma job (status $st)"
    if [[ -n "$job" ]]; then
        [[ "$job" =~ ^[0-9]+$ ]] || die "gemma_find_job printed an invalid job ID"
        log "Gemma job $1 is gone, but week $RUN_DATE has job $job in SLURM — waiting on it."
        GEMMA_JOB="$job"
    else
        log "Gemma job $1 ended without extraction_predicted.json."
        show_gemma_failure_log "$1"
        [[ "$GEMMA_RESUBMITTED" == false ]] || die "the resubmitted Gemma job failed too — giving up for this run."
        GEMMA_RESUBMITTED=true
        submit_gemma
    fi
    save_state
}

# Sets GEMMA_JOB; the caller records it.
submit_gemma() {
    local job st
    job="$(gemma_submit "$RUN_DATE")" && st=0 || st=$?
    (( st == 0 )) || die "gemma_submit failed (status $st)"
    [[ "$job" =~ ^[0-9]+$ ]] || die "gemma_submit printed an invalid job ID"
    log "Submitted Gemma job $job."
    GEMMA_JOB="$job"
}

show_gemma_failure_log() {
    local lines
    lines="$(gemma_failure_log "$1")" || lines="    (failure log unavailable)"
    log "Gemma job $1 error log (last lines):"
    printf '%s\n' "$lines" | tee -a "$LOG_DIR/pipeline.log" >&2
}

# ---------------------------------------------------------------------------
# GEMMA_DONE: KGC pipeline (ingest -> ... -> evaluation -> newsletter)
# ---------------------------------------------------------------------------
step_gemma_done() {
    local args=("run")
    checkpoint "IE"
    log "=== KGC: ingest -> ... -> evaluation -> newsletter ==="
    cd "$KGC_DIR"
    export KGC_IE_RAW_DIR="$IE_DIR/outputs/extraction"
    [[ "$SKIP_INGEST" == true ]] && args+=("--stages" "1:7")
    uv run python main.py "${args[@]}" 2>&1 | tee -a "$LOG_DIR/kgc.log"
    log "KGC complete — wrote outputs/kg/newsletter.json"
    advance_to KGC_DONE
}

# ---------------------------------------------------------------------------
# KGC_DONE: newsletter HTML + release summary for VERSION
# ---------------------------------------------------------------------------
step_kgc_done() {
    log "=== Render newsletter HTML + release summary ($VERSION) ==="
    cd "$KGC_DIR"
    uv run python scripts/render_newsletter.py 2>&1 | tee -a "$LOG_DIR/newsletter.log"
    uv run python scripts/render_summary.py --version "$VERSION" 2>&1 | tee -a "$LOG_DIR/newsletter.log"
    [[ -f "$(summary_file)" ]] || die "render_summary.py wrote no $(summary_file)"
    log "Newsletter: $KGC_DIR/outputs/newsletter.html; summary: $(summary_file)"
    advance_to NOTES_DONE
}
