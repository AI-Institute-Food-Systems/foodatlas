#!/usr/bin/env bash
# Weekly FoodAtlas refresh, run daily by cron: IE (local Gemma 4 via SLURM) ->
# KGC -> release notes -> S3 -> production RDS -> public bundle.
#
# Each run takes a lock, reads the week's state file and continues the week
# from the last step that finished, so a crash, reboot or GPU timeout is picked
# up by the next daily run instead of starting over. A new week opens at the
# first run on or after each Friday (UTC). States, evidence checks, alerts and
# manual operations: docs/weekly-pipeline-states.md
#
# Usage:
#   bash infra/local/scripts/run_weekly.sh [OPTIONS]
#
# Options:
#   (no mode flag)      Build: continue the week up to NOTES_DONE (stays open)
#   --build-and-publish Continue the week through PUBLISHED: S3 + production
#                       RDS + public bundle (the cron mode)
#   --ie-only           Build only up to GEMMA_DONE (stop before KGC)
#   --publish           Publish the current week without building; only from
#                       NOTES_DONE, S3_SYNCED or RDS_LOADED
#   --dry-run           At NOTES_DONE only: run the report, then preview the
#                       publish (sync --dryrun, no RDS, local bundle). Never
#                       changes the state file
#   --date YYYY_MM_DD   Run date of the week this run opens (only when no week
#                       is unfinished; between the last Friday and today)
#   --version vX.Y      Release version of the week this run opens (same rule;
#                       must be higher than the last published VERSION and
#                       have no release_notes/SUMMARY-vX.Y.md yet)
#
# VERSION of a new week: the higher of (highest release_notes/SUMMARY-vX.Y.md
# + 1) and (the last published VERSION + 1); after NO_RELEASE or an abandoned
# week it carries over unchanged. It never changes while the week is open.
#   --skip-ingest       Skip KGC ingest stage (ontologies rarely change)
#   --no-prompt         Non-interactive: skip checkpoints / auto-confirm publish
#
# Exit status: 0 done, or nothing to do (also when another run holds the lock);
# 1 failed — the week stays at its last finished step, FAILURES+1 unless this
# run advanced it, the next run retries; 2 usage error (never counted);
# 128+N killed by signal N (counted like 1; so is a run killed by SIGKILL).
#
# Required environment variables:
#   NCBI_EMAIL, NCBI_API_KEY     IE search (NCBI E-utilities)
#   GOOGLE_API_KEY               KGC trust stage (Gemini)
#   ANTHROPIC_API_KEY            KGC evaluation + newsletter (Claude)
#   AWS creds (publishing modes) Cert-based IAM Roles Anywhere profile 'weekly'
#                                (auto, no sso login); override via
#                                PUBLISH_AWS_PROFILE
#
# Alerts go to $WEEKLY_ALERT_LOG (default logs/weekly/ALERTS.log) and, if set,
# to `$WEEKLY_ALERT_CMD "<message>"` (a shell command line, may come from .env;
# killed after WEEKLY_ALERT_TIMEOUT s, default 60). Other knobs, mainly for
# tests: WEEKLY_STATE_FILE, WEEKLY_LOCK_FILE, WEEKLY_TODAY, WEEKLY_ALERT_AFTER
# (2), WEEKLY_STALL_HOURS (30). Gemma/SLURM settings: lib/weekly_gemma.sh.

set -euo pipefail

# ---------------------------------------------------------------------------
# Paths and libraries
# ---------------------------------------------------------------------------
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../../.." && pwd)"
IE_DIR="$REPO_ROOT/backend/ie"
KGC_DIR="$REPO_ROOT/backend/kgc"
AWS_DIR="$REPO_ROOT/infra/aws"

source "$SCRIPT_DIR/lib/weekly_state.sh"
source "$SCRIPT_DIR/lib/weekly_runs.sh"
source "$SCRIPT_DIR/lib/weekly_week.sh"
source "$SCRIPT_DIR/lib/weekly_steps.sh"
source "$SCRIPT_DIR/lib/weekly_publish.sh"

# ---------------------------------------------------------------------------
# Environment — first, so .env cannot overwrite the run's own variables below
# ---------------------------------------------------------------------------
# WEEKLY_TODAY is a test seam: a stray value in .env would freeze the date.
today_from_env="${WEEKLY_TODAY-}" today_was_set="${WEEKLY_TODAY+yes}"
for env_file in "$REPO_ROOT/.env" "$IE_DIR/.env" "$KGC_DIR/.env"; do
    if [[ -f "$env_file" ]]; then set -a; source "$env_file"; set +a; fi
done
if [[ -n "$today_was_set" ]]; then WEEKLY_TODAY="$today_from_env"; else unset WEEKLY_TODAY; fi
export GOOGLE_API_KEY="${GOOGLE_API_KEY:-${GEMINI_API_KEY:-}}"  # trust authenticates via GOOGLE_API_KEY
# Set AFTER sourcing .env, whose AWS_PROFILE=fa_kaichi (interactive SSO) must
# NOT hijack the unattended publish (cert-based profile, see ~/.foodatlas-aws).
export AWS_PROFILE="${PUBLISH_AWS_PROFILE:-weekly}"
export AWS_REGION="${AWS_REGION:-us-west-1}"
source "$SCRIPT_DIR/lib/weekly_gemma.sh"

# Run options (parse_arguments) and the week's state (read_state_file).
MODE=build ARG_DATE="" ARG_VERSION="" SKIP_INGEST=false INTERACTIVE=true DRY_RUN="" TODAY=""
RUN_DATE="" VERSION="" STATE="" GEMMA_JOB="" S3_VERSION="" FAILURES=0 HAVE_STATE=false
# Per-run flags.
STATE_ADVANCED=false ALERT_SENT=false GEMMA_RESUBMITTED=false GRAPH_UNCHANGED=false LOG_DIR=""
PRODUCTION_CONFIRMED=false

# ---------------------------------------------------------------------------
# Arguments
# ---------------------------------------------------------------------------
usage_error() {
    log "Usage error: $* (see the header of run_weekly.sh)"
    exit 2
}

parse_arguments() {
    local modes=()
    while [[ $# -gt 0 ]]; do
        case "$1" in
            --date|--version)
                [[ $# -ge 2 ]] || usage_error "$1 needs a value"
                if [[ "$1" == --date ]]; then ARG_DATE="$2"; else ARG_VERSION="$2"; fi
                shift 2 ;;
            --skip-ingest)       SKIP_INGEST=true; shift ;;
            --ie-only)           modes+=(ie-only); shift ;;
            --build-and-publish) modes+=(build-and-publish); shift ;;
            --publish)           modes+=(publish); shift ;;
            --dry-run)           DRY_RUN=1; shift ;;
            --no-prompt)         INTERACTIVE=false; shift ;;
            *)                   usage_error "unknown option: $1" ;;
        esac
    done
    [[ ${#modes[@]} -le 1 ]] || usage_error "pick one of --ie-only, --build-and-publish, --publish"
    MODE="${modes[0]:-build}"
    if [[ -n "$DRY_RUN" ]]; then
        [[ "$MODE" == build || "$MODE" == publish ]] || usage_error "--dry-run previews --publish only"
        MODE=dry-run
    fi
    validate_settings
    validate_date_and_version
}

# WEEKLY_* settings come from the environment or .env.
validate_settings() {
    : "${WEEKLY_STATE_FILE:=$SCRIPT_DIR/.weekly-state}"
    : "${WEEKLY_LOCK_FILE:=$SCRIPT_DIR/.pipeline-weekly.lock}"
    : "${WEEKLY_ALERT_LOG:=$SCRIPT_DIR/logs/weekly/ALERTS.log}"
    : "${WEEKLY_ALERT_AFTER:=2}" "${WEEKLY_STALL_HOURS:=30}" "${WEEKLY_ALERT_TIMEOUT:=60}"
    [[ "$WEEKLY_ALERT_AFTER" =~ ^[0-9]+$ ]] || usage_error "WEEKLY_ALERT_AFTER must be a number"
    [[ "$WEEKLY_STALL_HOURS" =~ ^[0-9]+$ ]] || usage_error "WEEKLY_STALL_HOURS must be a number"
    [[ "$WEEKLY_ALERT_TIMEOUT" =~ ^[1-9][0-9]*$ ]] || usage_error "WEEKLY_ALERT_TIMEOUT must be a number > 0"
    TODAY="${WEEKLY_TODAY:-$(date -u +%Y_%m_%d)}"
    valid_date "$TODAY" || usage_error "WEEKLY_TODAY must be a date (YYYY_MM_DD)"
}

validate_date_and_version() {
    if [[ -n "$ARG_DATE$ARG_VERSION" ]] && ! is_building_mode; then
        usage_error "--date/--version only apply to a run that opens a week (a building mode)"
    fi
    if [[ -n "$ARG_VERSION" && ! "$ARG_VERSION" =~ ^v[0-9]+\.[0-9]+$ ]]; then
        usage_error "--version must look like vX.Y"
    fi
    if [[ -n "$ARG_VERSION" && -e "$KGC_DIR/release_notes/SUMMARY-$ARG_VERSION.md" ]]; then
        usage_error "--version $ARG_VERSION already has release notes (release_notes/SUMMARY-$ARG_VERSION.md); pick an unused version"
    fi
    [[ -n "$ARG_DATE" ]] || return 0
    valid_date "$ARG_DATE" || usage_error "--date must be a valid date (YYYY_MM_DD)"
    [[ ! "$ARG_DATE" > "$TODAY" ]] || usage_error "--date $ARG_DATE is after today ($TODAY)"
    [[ ! "$ARG_DATE" < "$(last_friday "$TODAY")" ]] \
        || usage_error "--date $ARG_DATE is before this week's Friday ($(last_friday "$TODAY"))"
}

is_building_mode() {
    [[ "$MODE" == build || "$MODE" == ie-only || "$MODE" == build-and-publish ]]
}

is_publishing_mode() {
    [[ "$MODE" == build-and-publish || "$MODE" == publish || "$MODE" == dry-run ]]
}

# ---------------------------------------------------------------------------
# State checks before any work
# ---------------------------------------------------------------------------
load_state() {
    [[ -f "$WEEKLY_STATE_FILE" ]] || return 0
    if ! read_state_file; then
        send_alert "state file $WEEKLY_STATE_FILE is invalid ($STATE_ERROR); fix it by hand"
        die "invalid state file $WEEKLY_STATE_FILE ($STATE_ERROR) — left untouched."
    fi
    HAVE_STATE=true
    set_week_logs
}

check_mode_against_state() {
    case "$MODE" in
        publish)
            [[ "$STATE" == NOTES_DONE || "$STATE" == S3_SYNCED || "$STATE" == RDS_LOADED ]] \
                || usage_error "--publish needs a week at NOTES_DONE, S3_SYNCED or RDS_LOADED (now: ${STATE:-no week})" ;;
        dry-run)
            [[ "$STATE" == NOTES_DONE ]] \
                || usage_error "--dry-run needs a week at NOTES_DONE (now: ${STATE:-no week})" ;;
    esac
    if [[ -n "$ARG_DATE$ARG_VERSION" ]] && ! opens_week_with_none_unfinished; then
        usage_error "--date/--version only apply when this run opens a new week and none is unfinished" \
            "(week $RUN_DATE is at $STATE)"
    fi
    if [[ -n "$ARG_VERSION" && "$STATE" == PUBLISHED ]] && ! version_above "$ARG_VERSION" "$VERSION"; then
        usage_error "--version $ARG_VERSION is not higher than the last published $VERSION"
    fi
}

opens_week_with_none_unfinished() {
    [[ "$HAVE_STATE" == false ]] && return 0
    new_week_due && is_terminal "$STATE"
}

exit_if_week_done() {
    [[ "$HAVE_STATE" == true ]] && is_terminal "$STATE" || return 0
    if is_building_mode && new_week_due; then
        return 0
    fi
    log "Week $RUN_DATE is done ($STATE) — nothing to do until the next week opens."
    exit 0
}

validate_env() {
    local missing=()
    command -v uv &>/dev/null || die "uv not found on PATH."
    if is_building_mode; then
        command -v sbatch &>/dev/null    || die "sbatch not found on PATH."
        [[ -x "$GEMMA_ENV/bin/python" ]] || die "Gemma env missing: $GEMMA_ENV"
        [[ -d "$GEMMA_MODEL_DIR" ]]      || die "Gemma weights missing: $GEMMA_MODEL_DIR"
        [[ -z "${NCBI_EMAIL:-}" ]] && missing+=("NCBI_EMAIL")
        if [[ "$MODE" != ie-only ]]; then
            [[ -z "${GOOGLE_API_KEY:-}" ]]    && missing+=("GOOGLE_API_KEY (KGC trust)")
            [[ -z "${ANTHROPIC_API_KEY:-}" ]] && missing+=("ANTHROPIC_API_KEY (KGC eval + newsletter)")
        fi
        [[ -z "${NCBI_API_KEY:-}" ]] && log "WARN: NCBI_API_KEY unset — PubMed search ~3x slower."
    fi
    if is_publishing_mode; then
        command -v aws &>/dev/null || die "aws CLI not found (required to publish)."
        aws sts get-caller-identity &>/dev/null \
            || missing+=("valid AWS credentials (profile '$AWS_PROFILE' — check the cert in ~/.foodatlas-aws)")
    fi
    [[ ${#missing[@]} -eq 0 ]] || die "Missing required environment: ${missing[*]}"
}

# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
parse_arguments "$@"
acquire_lock
remove_stale_temp_files
load_state
check_mode_against_state
arm_failure_trap
begin_attempt
log "Weekly run started (mode=$MODE, today=$TODAY, week=${RUN_DATE:-none}, state=${STATE:-none})"
exit_if_week_done
validate_env
apply_unrecorded_sync_guard
if [[ "$MODE" == dry-run ]]; then
    preview_publish
    exit 0
fi
if is_building_mode; then
    decide_week
fi
continue_week

case "$STATE" in
    PUBLISHED)  log "Week $RUN_DATE published as $VERSION." ;;
    NO_RELEASE) log "Week $RUN_DATE ended without a release ($VERSION stays free)." ;;
    *)          log "Run finished at $STATE; the week stays open." ;;
esac
