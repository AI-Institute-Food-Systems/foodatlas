#!/usr/bin/env bash
# Week state file, logging and alerts for run_weekly.sh. Sourced, never
# executed. Keys and codes: docs/weekly-pipeline-states.md.

STATE_CODES=(STARTED IE_DONE GEMMA_QUEUED GEMMA_DONE KGC_DONE NOTES_DONE
             S3_SYNCED RDS_LOADED PUBLISHED NO_RELEASE)
STATE_KEYS=(RUN_DATE VERSION STATE GEMMA_JOB S3_VERSION FAILURES)

# ---------------------------------------------------------------------------
# Logging — stderr, never stdout: the Gemma library returns values on stdout
# ---------------------------------------------------------------------------
log() {
    local line
    line="[$(date -u '+%Y-%m-%d %H:%M:%S')] $*"
    if [[ -n "${LOG_DIR:-}" ]]; then
        printf '%s\n' "$line" >> "$LOG_DIR/pipeline.log"
    fi
    printf '%s\n' "$line" >&2
}

die() {
    log "ERROR: $*"
    exit 1
}

# ---------------------------------------------------------------------------
# State codes and dates
# ---------------------------------------------------------------------------
state_index() {
    local i
    for i in "${!STATE_CODES[@]}"; do
        if [[ "${STATE_CODES[$i]}" == "$1" ]]; then
            echo "$i"
            return 0
        fi
    done
    return 1
}

state_before() {
    local a b
    a="$(state_index "$1")"
    b="$(state_index "$2")"
    (( a < b ))
}

is_terminal() {
    [[ "$1" == PUBLISHED || "$1" == NO_RELEASE ]]
}

valid_date() {
    [[ "$1" =~ ^[0-9]{4}_[0-9]{2}_[0-9]{2}$ ]] \
        && [[ "$(date -u -d "${1//_/-}" +%Y_%m_%d 2>/dev/null)" == "$1" ]]
}

# ---------------------------------------------------------------------------
# State file — parsed, never sourced; validated on every read and write
# ---------------------------------------------------------------------------
# Args: RUN_DATE VERSION STATE GEMMA_JOB S3_VERSION FAILURES. On failure the
# offending key is in STATE_ERROR (never the raw value, which may be hostile).
state_values_valid() {
    STATE_ERROR=""
    valid_date "$1"                       || STATE_ERROR="bad RUN_DATE"
    [[ "$2" =~ ^v[0-9]+\.[0-9]+$ ]]       || STATE_ERROR="bad VERSION"
    state_index "$3" >/dev/null           || STATE_ERROR="bad STATE"
    [[ "$4" =~ ^[0-9]*$ ]]                || STATE_ERROR="bad GEMMA_JOB"
    [[ "$5" =~ ^([0-9]{8}T[0-9]{6}Z)?$ ]] || STATE_ERROR="bad S3_VERSION"
    [[ "$6" =~ ^[0-9]+$ ]]                || STATE_ERROR="bad FAILURES"
    if [[ "$3" == GEMMA_QUEUED && -z "$4" ]]; then
        STATE_ERROR="GEMMA_JOB required at GEMMA_QUEUED"
    fi
    if [[ -z "$5" && ( "$3" == S3_SYNCED || "$3" == RDS_LOADED ) ]]; then
        STATE_ERROR="S3_VERSION required at $3"
    fi
    [[ -z "$STATE_ERROR" ]]
}

# Loads $WEEKLY_STATE_FILE into the state globals; returns 1 (reason in
# STATE_ERROR, globals untouched) unless it holds exactly the six keys, each
# once, as KEY=value lines (blank lines allowed) with valid values.
read_state_file() {
    local line key
    local -A values=()
    STATE_ERROR=""
    while IFS= read -r line || [[ -n "$line" ]]; do
        [[ -z "$line" ]] && continue
        if [[ ! "$line" =~ ^([A-Z0-9_]+)=(.*)$ ]]; then
            STATE_ERROR="malformed line"
            return 1
        fi
        key="${BASH_REMATCH[1]}"
        if [[ " ${STATE_KEYS[*]} " != *" $key "* || -n "${values[$key]+set}" ]]; then
            STATE_ERROR="unknown or repeated key $key"
            return 1
        fi
        values[$key]="${BASH_REMATCH[2]}"
    done < "$WEEKLY_STATE_FILE"
    for key in "${STATE_KEYS[@]}"; do
        if [[ -z "${values[$key]+set}" ]]; then
            STATE_ERROR="missing key $key"
            return 1
        fi
    done
    state_values_valid "${values[RUN_DATE]}" "${values[VERSION]}" "${values[STATE]}" \
        "${values[GEMMA_JOB]}" "${values[S3_VERSION]}" "${values[FAILURES]}" || return 1
    RUN_DATE="${values[RUN_DATE]}"
    VERSION="${values[VERSION]}"
    STATE="${values[STATE]}"
    GEMMA_JOB="${values[GEMMA_JOB]}"
    S3_VERSION="${values[S3_VERSION]}"
    FAILURES="${values[FAILURES]}"
}

# Atomic: a crash mid-write leaves the previous file, never a partial one. The
# temp file sits next to the state file — mv across filesystems would copy.
save_state() {
    local tmp
    [[ -z "$DRY_RUN" ]] || die "internal error: --dry-run must never write the state file"
    state_values_valid "$RUN_DATE" "$VERSION" "$STATE" "$GEMMA_JOB" "$S3_VERSION" "$FAILURES" \
        || die "refusing to write an invalid state ($STATE_ERROR)"
    tmp="$(mktemp "$WEEKLY_STATE_FILE.tmp.XXXXXX")"
    if ! printf 'RUN_DATE=%s\nVERSION=%s\nSTATE=%s\nGEMMA_JOB=%s\nS3_VERSION=%s\nFAILURES=%s\n' \
            "$RUN_DATE" "$VERSION" "$STATE" "$GEMMA_JOB" "$S3_VERSION" "$FAILURES" > "$tmp" \
        || ! mv -f "$tmp" "$WEEKLY_STATE_FILE"; then
        rm -f "$tmp"
        die "could not write $WEEKLY_STATE_FILE"
    fi
}

advance_to() {
    local from="$STATE"
    STATE="$1"
    FAILURES=0
    save_state
    STATE_ADVANCED=true
    log "State: $from -> $STATE"
}

# Args: earlier code, missing evidence. Not an advance: FAILURES is kept.
move_back_to() {
    [[ -z "$DRY_RUN" ]] || die "evidence missing at $STATE ($2); a real run would move back to $1"
    log "Evidence missing at $STATE ($2) — moving back to $1."
    STATE="$1"
    save_state
}

# ---------------------------------------------------------------------------
# Alerts — placeholder channel: ALERTS.log + optional $WEEKLY_ALERT_CMD
# ---------------------------------------------------------------------------
# The command gets the message as its last argument; it runs through bash -c
# so quoting in $WEEKLY_ALERT_CMD works, time-limited, and without the lock's
# fd 9 so nothing it leaves running can hold the lock.
send_alert() {
    local message log_path="${LOG_DIR:+$LOG_DIR/pipeline.log}"
    if [[ "$ALERT_SENT" == true ]]; then
        log "Alert not sent (one per run): $*"
        return 0
    fi
    ALERT_SENT=true
    message="[$(date -u '+%Y-%m-%d %H:%M:%S')] RUN_DATE=${RUN_DATE:--} VERSION=${VERSION:--}"
    message+=" STATE=${STATE:--} FAILURES=${FAILURES:--} log=${log_path:--} reason: $*"
    log "ALERT: $*"
    { mkdir -p "$(dirname "$WEEKLY_ALERT_LOG")" && printf '%s\n' "$message" >> "$WEEKLY_ALERT_LOG"; } \
        || log "WARN: could not append to $WEEKLY_ALERT_LOG"
    if [[ -n "${WEEKLY_ALERT_CMD:-}" ]]; then
        timeout "$WEEKLY_ALERT_TIMEOUT" bash -c "$WEEKLY_ALERT_CMD \"\$1\"" weekly-alert "$message" \
            9>&- >&2 || log "WARN: alert command failed or timed out: $WEEKLY_ALERT_CMD"
    fi
}
