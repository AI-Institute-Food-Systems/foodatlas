#!/usr/bin/env bash
# Publish steps of run_weekly.sh (NOTES_DONE -> S3_SYNCED -> RDS_LOADED ->
# PUBLISHED), the S3 LATEST checks, the unrecorded-sync guard and the
# --dry-run preview. Sourced, never executed.

# ---------------------------------------------------------------------------
# NOTES_DONE: release report -> confirm -> S3 sync
# ---------------------------------------------------------------------------
step_notes_done() {
    run_release_report
    if [[ "$GRAPH_UNCHANGED" == true && "$MODE" != publish ]]; then
        end_week_unchanged
        return 0
    fi
    confirm_production_change
    log "=== LIVE: publish KGC outputs to S3 ==="
    cd "$KGC_DIR"
    ./scripts/sync-outputs-to-s3.sh 2>&1 | tee -a "$LOG_DIR/s3.log"
    record_s3_version
}

# CHANGELOG.md is required by the S3 sync; the report writes it by diffing
# against data/PreviousFAKG, and exits 3 when the graph equals that baseline —
# such a week is not a release. A manual --publish ignores 3 (republishing is
# deliberate). No baseline → placeholder, loudly warned, not silently faked.
run_release_report() {
    local status=0
    log "=== KGC release report (CHANGELOG.md) ==="
    cd "$KGC_DIR"
    uv run python main.py report --fail-if-unchanged 2>&1 | tee -a "$LOG_DIR/report.log" || status=$?
    case "$status" in
        0) ;;
        3) GRAPH_UNCHANGED=true
           log "Graph identical to the last release." ;;
        *) log "  WARN: report failed (no data/PreviousFAKG baseline?) — writing placeholder."
           printf '# FoodAtlas KG — %s\n\nDiff report unavailable on this host.\n' "$RUN_DATE" \
               > "$KGC_DIR/outputs/kg/CHANGELOG.md" ;;
    esac
}

# The version was reserved before the build; freeing it lets the next week
# with new data take it.
end_week_unchanged() {
    rm -f "$(summary_file)"
    log "Nothing new this week — removed release_notes/SUMMARY-$VERSION.md; $VERSION stays free."
    advance_to NO_RELEASE
}

# Asked once per week, before whichever production change comes first: the S3
# sync, the RDS load or the bundle (a resumed or finishing week starts later).
confirm_production_change() {
    local response
    [[ "$INTERACTIVE" == true && "$PRODUCTION_CONFIRMED" == false ]] || return 0
    log "About to change the LIVE site from $STATE (week $RUN_DATE, $VERSION): S3 sync ->" \
        "production RDS rebuild (mv_* tables) -> public bundle, from this step on."
    read_answer "Proceed with the PRODUCTION update? [y/N] "
    [[ "$ANSWER" =~ ^[Yy]$ ]] || { log "Publish declined by user."; exit 0; }
    PRODUCTION_CONFIRMED=true
}

# The sync moves LATEST and snapshots outputs/kg/ under the same name; both
# must agree before the database load trusts that name.
record_s3_version() {
    local latest snapshot
    latest="$(read_s3_latest)" || die "the sync finished but S3 outputs/LATEST could not be read"
    snapshot="$(newest_snapshot)"
    [[ "$latest" == "$snapshot" ]] \
        || die "S3 outputs/LATEST ($(printable "$latest")) is not the newest data/PreviousFAKG snapshot ($snapshot)"
    S3_VERSION="$latest"
    log "KGC outputs uploaded as $S3_VERSION (the website still serves the old data)."
    advance_to S3_SYNCED
}

# ---------------------------------------------------------------------------
# S3_SYNCED / RDS_LOADED: production database, then the public bundle
# ---------------------------------------------------------------------------
step_s3_synced() {
    confirm_production_change
    log "=== LIVE: load production RDS from $S3_VERSION (Fargate ETL) ==="
    cd "$AWS_DIR"
    ./scripts/run-data-load.sh "$S3_VERSION" 2>&1 | tee -a "$LOG_DIR/rds.log"
    log "Production RDS load complete — live website now serves the new data."
    advance_to RDS_LOADED
}

step_rds_loaded() {
    confirm_production_change
    log "=== LIVE: publish public release bundle ($VERSION) ==="
    cd "$KGC_DIR"
    # The run date, not "today": a week finished late keeps its release date.
    ./scripts/publish-bundle.sh "$VERSION" "release_notes/SUMMARY-$VERSION.md" \
        --kgc-run "$S3_VERSION" --release-date "${RUN_DATE//_/-}" 2>&1 | tee -a "$LOG_DIR/bundle.log"
    log "Public bundle published: foodatlas-$VERSION.zip (downloads bucket + index.json)."
    advance_to PUBLISHED
}

# ---------------------------------------------------------------------------
# S3 outputs/LATEST and the release baseline snapshots
# ---------------------------------------------------------------------------
# Unlike _lib.sh's read_latest, a failed read is an error, never "".
read_s3_latest() {
    source "$KGC_DIR/scripts/_lib.sh" || return 1
    resolve_kgc_bucket || return 1
    aws s3 cp "s3://$BUCKET/outputs/LATEST" - --region "$REGION"
}

printable() {
    local text="${1//[^A-Za-z0-9_.:-]/?}"
    echo "${text:0:60}"
}

check_s3_latest_unchanged() {
    local latest
    latest="$(read_s3_latest)" || die "could not read S3 outputs/LATEST to confirm $S3_VERSION is still current"
    [[ "$latest" == "$S3_VERSION" ]] && return 0
    send_alert "S3 outputs/LATEST is '$(printable "$latest")', not this week's $S3_VERSION —" \
        "production was changed outside this run"
    die "S3 outputs/LATEST changed outside this run — resolve by hand (docs/weekly-pipeline-states.md)."
}

# Same rule as backend/kgc/src/pipeline/report/load_old.py: greatest name
# among real directories, symlinks ignored.
newest_snapshot() {
    local dir
    for dir in "$KGC_DIR/data/PreviousFAKG"/*/; do
        dir="${dir%/}"
        if [[ -d "$dir" && ! -L "$dir" ]]; then printf '%s\n' "${dir##*/}"; fi
    done | LC_ALL=C sort | tail -n 1
}

# Every *.parquet in $1 has a byte-identical twin in $2 and vice versa.
same_parquet_files() {
    local file count=0
    for file in "$1"/*.parquet; do
        [[ -f "$file" ]] || continue
        cmp -s "$file" "$2/${file##*/}" || return 1
        count=$((count + 1))
    done
    for file in "$2"/*.parquet; do
        [[ -f "$file" ]] || continue
        [[ -f "$1/${file##*/}" ]] || return 1
    done
    (( count > 0 ))
}

# Every *.parquet already in snapshot $2 is its outputs/kg ($1) twin or the
# start of it (a copy cut short) — anything else means outputs/kg changed.
snapshot_is_cut_short_copy() {
    local file size
    for file in "$2"/*.parquet; do
        [[ -f "$file" ]] || continue
        [[ -f "$1/${file##*/}" ]] || return 1
        size="$(stat -c %s "$file")" || return 1
        cmp -s -n "$size" "$file" "$1/${file##*/}" || return 1
    done
}

# Prints the newest snapshot's name if it was taken after this week's summary
# was written (so by a sync of this build); returns 1 otherwise.
snapshot_after_summary() {
    local summary snapshot summary_mtime summary_time
    summary="$(summary_file)"
    [[ -f "$summary" ]] || return 1
    snapshot="$(newest_snapshot)" || return 1
    [[ "$snapshot" =~ ^[0-9]{8}T[0-9]{6}Z$ ]] || return 1
    summary_mtime="$(stat -c %Y "$summary")" || return 1
    summary_time="$(date -u -d "@$summary_mtime" +%Y%m%dT%H%M%SZ)" || return 1
    [[ "$snapshot" > "$summary_time" ]] || return 1
    printf '%s\n' "$snapshot"
}

# A run that died after the sync moved LATEST but before S3_SYNCED was written:
# rerunning the report would diff the build against its own snapshot, call it
# unchanged and end the week NO_RELEASE — the website would never get it. A
# snapshot cut short (the sync died mid-copy) still proves the upload if LATEST
# names it; it is completed from outputs/kg, unchanged since the upload.
apply_unrecorded_sync_guard() {
    local snapshot snapshot_dir latest built="$KGC_DIR/outputs/kg"
    [[ "$HAVE_STATE" == true && "$STATE" == NOTES_DONE ]] || return 0
    snapshot="$(snapshot_after_summary)" || return 0
    snapshot_dir="$KGC_DIR/data/PreviousFAKG/$snapshot"
    if ! same_parquet_files "$built" "$snapshot_dir"; then
        compgen -G "$built/*.parquet" >/dev/null || return 0
        snapshot_is_cut_short_copy "$built" "$snapshot_dir" || return 0
        latest="$(read_s3_latest)" || die "could not read S3 outputs/LATEST to check snapshot $snapshot"
        [[ "$latest" == "$snapshot" ]] || return 0
        if [[ -z "$DRY_RUN" ]]; then
            cp "$built"/*.parquet "$snapshot_dir/"
            log "Snapshot $snapshot was incomplete; LATEST names it, so it was completed from outputs/kg."
        fi
    fi
    if [[ -n "$DRY_RUN" ]]; then
        log "[dry-run] This build was already uploaded as $snapshot; a real run records S3_SYNCED" \
            "and loads RDS. Nothing to preview."
        exit 0
    fi
    log "Build already uploaded as $snapshot before S3_SYNCED was recorded — skipping report and sync."
    S3_VERSION="$snapshot"
    advance_to S3_SYNCED
}

# ---------------------------------------------------------------------------
# --dry-run: preview the publish at NOTES_DONE; never writes the state file
# ---------------------------------------------------------------------------
preview_publish() {
    check_evidence
    run_release_report
    if [[ "$GRAPH_UNCHANGED" == true ]]; then
        log "[dry-run] WARN: graph unchanged — --build-and-publish would end the week NO_RELEASE" \
            "(summary kept); --publish would publish anyway."
    fi
    log "=== DRY-RUN: publish KGC outputs to S3 ==="
    cd "$KGC_DIR"
    ./scripts/sync-outputs-to-s3.sh --dry-run 2>&1 | tee -a "$LOG_DIR/s3.log"
    # run-data-load.sh would load whatever LATEST points at; nothing new is there.
    log "[dry-run] would load production RDS via Fargate ETL — skipped."
    log "=== DRY-RUN: publish public release bundle ($VERSION) ==="
    ./scripts/publish-bundle.sh "$VERSION" "release_notes/SUMMARY-$VERSION.md" \
        --release-date "${RUN_DATE//_/-}" --dry-run 2>&1 | tee -a "$LOG_DIR/bundle.log"
    log "DRY-RUN complete — nothing was uploaded or loaded; state file unchanged."
}
