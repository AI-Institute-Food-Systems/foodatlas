#!/usr/bin/env bash
# Run bookkeeping for run_weekly.sh: the lock, the stalled-run alert, and
# counting failed runs — through the EXIT trap, and through an "attempt" file
# for runs killed where no trap runs (SIGKILL, OOM kill, power loss). Sourced,
# never executed.

# ---------------------------------------------------------------------------
# Lock — flock, released by the kernel when the holder dies; never deleted
# ---------------------------------------------------------------------------
acquire_lock() {
    exec 9>>"$WEEKLY_LOCK_FILE"
    if flock -n 9; then
        return 0
    fi
    log "Another weekly run holds $WEEKLY_LOCK_FILE — nothing to do."
    alert_if_lock_holder_stalled
    exit 0
}

# The holder may legitimately block for many hours in gemma_wait, which logs
# every poll, so progress is the newest file in its week's log dir.
alert_if_lock_holder_stalled() {
    local week_logs newest file mtime idle_s
    if [[ ! -f "$WEEKLY_STATE_FILE" ]] || ! read_state_file || is_terminal "$STATE"; then
        return 0
    fi
    week_logs="$SCRIPT_DIR/logs/weekly/$RUN_DATE"
    newest="$(stat -c %Y "$WEEKLY_STATE_FILE")"
    for file in "$week_logs"/*; do
        [[ -f "$file" ]] || continue
        mtime="$(stat -c %Y "$file")"
        if (( mtime > newest )); then newest="$mtime"; fi
    done
    idle_s=$(( $(date +%s) - newest ))
    if (( idle_s > WEEKLY_STALL_HOURS * 3600 )); then
        send_alert "the run holding the lock looks stalled: nothing written to the state file" \
            "or $week_logs for $(( idle_s / 3600 )) h"
    fi
}

# Left by a run killed in the middle of a state write; only a lock holder may
# remove them.
remove_stale_temp_files() {
    rm -f "$WEEKLY_STATE_FILE".tmp.*
}

# ---------------------------------------------------------------------------
# Failure counting — armed once the lock is held and arguments and state are valid
# ---------------------------------------------------------------------------
arm_failure_trap() {
    trap on_exit EXIT
    trap 'exit 129' HUP
    trap 'exit 130' INT
    trap 'exit 143' TERM
}

on_exit() {
    local rc=$?
    set +e
    if [[ "$rc" -ne 0 && -z "$DRY_RUN" ]]; then
        if [[ "$STATE_ADVANCED" == false ]]; then
            record_failure "exit $rc"
        else
            # Not counted (the run moved the week on), but never silent.
            log "Run failed (exit $rc) at STATE=$STATE after moving the week on — not counted in FAILURES."
        fi
    fi
    if [[ -z "$DRY_RUN" ]]; then rm -f "$(attempt_file)"; fi
    exit "$rc"
}

# $1 = how the failed run ended.
record_failure() {
    if [[ ! -f "$WEEKLY_STATE_FILE" ]] || ! read_state_file; then
        log "Run failed ($1); no valid state file to count it in."
        return 0
    fi
    FAILURES=$((10#$FAILURES + 1))
    save_state
    log "Run failed ($1) with STATE=$STATE unchanged — FAILURES=$FAILURES."
    if (( FAILURES >= WEEKLY_ALERT_AFTER )); then
        send_alert "$FAILURES runs in a row failed at $STATE (last: $1)"
    fi
}

# ---------------------------------------------------------------------------
# Attempt file — "RUN_DATE STATE" at the start of every run, removed on exit
# ---------------------------------------------------------------------------
attempt_file() {
    echo "$WEEKLY_STATE_FILE.attempt"
}

# A leftover attempt file means the previous run died without its EXIT trap.
# Like any failed run, it counts only if it had not moved the week on.
# --dry-run neither counts nor writes one (it never writes the state).
begin_attempt() {
    local attempt recorded=""
    attempt="$(attempt_file)"
    [[ -z "$DRY_RUN" ]] || return 0
    if [[ -f "$attempt" ]]; then
        IFS= read -r recorded < "$attempt" || true
        if [[ "$HAVE_STATE" == true && "$recorded" == "$RUN_DATE $STATE" ]]; then
            record_failure "killed without cleanup"
        else
            log "The previous run ended without cleanup after moving the week on — not counted."
        fi
    fi
    printf '%s %s\n' "${RUN_DATE:--}" "${STATE:--}" > "$attempt"
}
