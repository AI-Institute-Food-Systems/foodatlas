#!/usr/bin/env bash
# Weeks for run_weekly.sh: when a new week is due, what happens to the current
# one, and whether a stopped step's evidence still exists. Sourced, never
# executed. Rules: docs/weekly-pipeline-states.md.

# ---------------------------------------------------------------------------
# Paths of the week's outputs
# ---------------------------------------------------------------------------
filtered_input() {
    echo "$IE_DIR/outputs/filtering/$RUN_DATE/filtered_sentences/information_extraction_input.tsv"
}

summary_file() {
    echo "$KGC_DIR/release_notes/SUMMARY-$VERSION.md"
}

set_week_logs() {
    LOG_DIR="$SCRIPT_DIR/logs/weekly/$RUN_DATE"
    mkdir -p "$LOG_DIR"
    export IE_DATE="$RUN_DATE"
}

# ---------------------------------------------------------------------------
# Dates (UTC, YYYY_MM_DD) and versions
# ---------------------------------------------------------------------------
utc_stamp() {
    date -u +%Y%m%dT%H%M%SZ
}

# The most recent Friday on or before $1.
last_friday() {
    local day="${1//_/-}" weekday
    weekday="$(date -u -d "$day" +%u)"
    date -u -d "$day -$(( (weekday + 2) % 7 )) days" +%Y_%m_%d
}

new_week_due() {
    [[ "$HAVE_STATE" == false ]] && return 0
    [[ "$(last_friday "$TODAY")" > "$RUN_DATE" ]]
}

# Bump the highest SUMMARY-vX.Y.md in release_notes/ (v4.2 -> v4.3).
next_version() {
    local latest major minor
    latest=$(ls "$KGC_DIR"/release_notes/SUMMARY-v*.md 2>/dev/null \
        | sed -E 's|.*/SUMMARY-v([0-9]+\.[0-9]+)\.md|\1|' \
        | sort -t. -k1,1n -k2,2n | tail -1) || true
    [[ -z "$latest" ]] && { echo "v4.3"; return; }
    major="${latest%%.*}"; minor="${latest##*.}"
    echo "v${major}.$((minor + 1))"
}

bump_version() {
    local number="${1#v}"
    echo "v${number%%.*}.$(( 10#${number##*.} + 1 ))"
}

# 0 iff version $1 is higher than version $2.
version_above() {
    local a="${1#v}" b="${2#v}"
    (( 10#${a%%.*} > 10#${b%%.*} || (10#${a%%.*} == 10#${b%%.*} && 10#${a##*.} > 10#${b##*.}) ))
}

# A version is reserved per week and only freed by NO_RELEASE. After a
# publish, a missing SUMMARY file must not hand out the published one again.
version_for_new_week() {
    local version
    if [[ -n "$ARG_VERSION" ]]; then
        echo "$ARG_VERSION"
    elif [[ "$HAVE_STATE" == true && "$STATE" == NO_RELEASE ]]; then
        echo "$VERSION"
    else
        version="$(next_version)"
        if [[ "$HAVE_STATE" == true ]] && version_above "$(bump_version "$VERSION")" "$version"; then
            version="$(bump_version "$VERSION")"
        fi
        echo "$version"
    fi
}

# ---------------------------------------------------------------------------
# Week decision (building modes only)
# ---------------------------------------------------------------------------
# A kept week that needs no GPU is finished first and the new week opened in
# the same run; one waiting on its Gemma job keeps the run, and the new week
# opens on a later run once it ends.
decide_week() {
    local version
    new_week_due || return 0
    if [[ "$HAVE_STATE" == true ]] && ! is_terminal "$STATE"; then
        if ! state_before "$STATE" S3_SYNCED; then
            finish_publishing_week
        elif week_should_be_abandoned; then
            abandon_week
            open_week "$VERSION"
            return 0
        elif gemma_extraction_done "$RUN_DATE"; then
            log "New week due — finishing week $RUN_DATE first (its extraction is done)."
            continue_week
        fi
        if ! is_terminal "$STATE"; then
            log "New week due, but week $RUN_DATE stays open at $STATE; the new week opens once it ends."
            return 0
        fi
    fi
    version="$(version_for_new_week)"
    open_week "$version"
}

# Any week stopped before S3_SYNCED, unless it needs no new Gemma run: its
# extraction is finished, or its Gemma job is still in SLURM (recorded or not
# — cancelling would put the replacement at the back of a busy queue).
week_should_be_abandoned() {
    local job st
    state_before "$STATE" S3_SYNCED || return 1
    if gemma_extraction_done "$RUN_DATE"; then
        log "Week $RUN_DATE's extraction is finished."
        return 1
    fi
    if [[ -n "$GEMMA_JOB" ]]; then
        gemma_job_active "$GEMMA_JOB" && st=0 || st=$?
        case "$st" in
            0) log "Week $RUN_DATE's Gemma job $GEMMA_JOB is still in SLURM."
               return 1 ;;
            1) ;;
            *) die "could not check Gemma job $GEMMA_JOB in SLURM (status $st) — week not abandoned" ;;
        esac
    fi
    job="$(gemma_find_job "$RUN_DATE")" && st=0 || st=$?
    (( st == 0 )) || die "could not look up week $RUN_DATE's Gemma job (status $st) — week not abandoned"
    [[ -z "$job" ]] && return 0
    [[ "$job" =~ ^[0-9]+$ ]] || die "gemma_find_job printed an invalid job ID — week not abandoned"
    log "Week $RUN_DATE has Gemma job $job in SLURM."
    return 1
}

# S3 already points at this build: publishing it is the only safe way forward.
finish_publishing_week() {
    [[ "$MODE" == build-and-publish ]] \
        || die "Week $RUN_DATE is uploaded ($STATE) but not published, and a new week is due." \
               "Finish it first: run_weekly.sh --publish"
    log "New week due — finishing publishing week $RUN_DATE ($VERSION) first."
    continue_week
}

# Its articles are not lost: the pending ledger hands them to the next run and
# KGC reads every week's extractions, so every folder is kept.
abandon_week() {
    log "New week due — abandoning week $RUN_DATE at $STATE (its folders are kept)."
    cancel_week_jobs
    move_staging_aside ""
    send_alert "abandoned week $RUN_DATE at $STATE; opening week $TODAY with $VERSION"
}

cancel_week_jobs() {
    local job st
    if [[ -n "$GEMMA_JOB" ]]; then
        gemma_cancel "$GEMMA_JOB" "$RUN_DATE" && st=0 || st=$?
        (( st == 0 )) || die "could not cancel Gemma job $GEMMA_JOB (status $st) — week not abandoned"
    fi
    job="$(gemma_find_job "$RUN_DATE")" && st=0 || st=$?
    (( st == 0 )) || die "could not look up week $RUN_DATE's Gemma job (status $st) — week not abandoned"
    [[ -z "$job" ]] && return 0
    [[ "$job" =~ ^[0-9]+$ ]] || die "gemma_find_job printed an invalid job ID — week not abandoned"
    gemma_cancel "$job" "$RUN_DATE" && st=0 || st=$?
    (( st == 0 )) || die "could not cancel Gemma job $job (status $st) — week not abandoned"
}

# A leftover staging folder would be promoted under the wrong date (the IE
# runner resumes from any _YYYY_MM_DD folder). $1 = date whose folder stays.
move_staging_aside() {
    local search="$IE_DIR/outputs/search" dir name
    for dir in "$search"/_[0-9][0-9][0-9][0-9]_[0-9][0-9]_[0-9][0-9]; do
        [[ -d "$dir" ]] || continue
        name="${dir##*/}"
        [[ "$name" == "_$1" ]] && continue
        mkdir -p "$search/_stale"
        mv "$dir" "$search/_stale/$name.$(utc_stamp)"
        log "Moved search staging folder $name to search/_stale/."
    done
}

open_week() {
    RUN_DATE="${ARG_DATE:-$TODAY}"
    VERSION="$1"
    STATE=STARTED
    GEMMA_JOB=""
    S3_VERSION=""
    FAILURES=0
    save_state
    HAVE_STATE=true
    STATE_ADVANCED=true
    # A confirmation covers one week's release, not the next one's.
    PRODUCTION_CONFIRMED=false
    set_week_logs
    log "Opened week $RUN_DATE (release $VERSION)."
}

# ---------------------------------------------------------------------------
# Evidence — re-check what a finished step left behind before building on it
# ---------------------------------------------------------------------------
check_evidence() {
    while :; do
        case "$STATE" in
            IE_DONE)
                [[ -f "$(filtered_input)" ]] && return 0
                move_back_to STARTED "filtered input missing" ;;
            GEMMA_DONE|KGC_DONE|NOTES_DONE)
                if ! gemma_extraction_done "$RUN_DATE"; then
                    move_back_to IE_DONE "extraction_predicted.json missing"
                    continue
                fi
                [[ "$STATE" != NOTES_DONE || -f "$(summary_file)" ]] && return 0
                move_back_to KGC_DONE "SUMMARY-$VERSION.md missing" ;;
            S3_SYNCED)
                check_s3_latest_unchanged
                return 0 ;;
            *)
                return 0 ;;
        esac
    done
}
