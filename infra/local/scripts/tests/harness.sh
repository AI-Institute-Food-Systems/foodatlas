#!/usr/bin/env bash
# Shared setup and asserts for the run_weekly.sh driver tests (test_driver_*.sh).
# Each test runs in its own subshell against a copy of the scripts in a fake
# repo tree under mktemp -d. Every external command the driver could reach is
# a stub first on PATH, and AWS credentials point nowhere, so nothing real runs.

set -euo pipefail

HARNESS_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SCRIPTS_SRC="$(cd "$HARNESS_DIR/.." && pwd)"
SOURCE_REPO="$(cd "$SCRIPTS_SRC/../../.." && pwd)"
GUARDED_COMMANDS=(aws sbatch srun salloc squeue scancel scontrol nvidia-smi uv)
TESTS_PASSED=0
TESTS_FAILED=0
BASELINE_SNAPSHOT=20261127T150837Z

# ---------------------------------------------------------------------------
# Fake tree
# ---------------------------------------------------------------------------
make_tree() {
    T="$(mktemp -d)"
    install_stubs
    guard_path
    REPO="$T/repo"
    SCRIPTS="$REPO/infra/local/scripts"
    IE="$REPO/backend/ie"
    KGC="$REPO/backend/kgc"
    install_scripts
    install_backends
    export_test_env
}

# Must run before anything else in a test: nothing may reach a real command.
install_stubs() {
    local cmd
    mkdir -p "$T/bin"
    for cmd in sbatch srun salloc squeue scancel scontrol nvidia-smi; do
        cp "$HARNESS_DIR/stubs/forbidden" "$T/bin/$cmd"
    done
    cp "$HARNESS_DIR/stubs/aws" "$HARNESS_DIR/stubs/uv" "$T/bin/"
    chmod +x "$T/bin"/*
    export PATH="$T/bin:$PATH"
    export AWS_CONFIG_FILE=/dev/null AWS_SHARED_CREDENTIALS_FILE=/dev/null
    export AWS_PROFILE=none PUBLISH_AWS_PROFILE=none
    unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN
}

guard_path() {
    local cmd
    for cmd in "${GUARDED_COMMANDS[@]}"; do
        if [[ "$(command -v "$cmd")" != "$T/bin/$cmd" ]]; then
            echo "ABORT: $cmd does not resolve into the stub dir $T/bin" >&2
            exit 99
        fi
    done
}

# The fake Gemma library is installed explicitly: a real one must never be
# picked up by accident.
install_scripts() {
    local lib
    mkdir -p "$SCRIPTS/lib"
    cp "$SCRIPTS_SRC/run_weekly.sh" "$SCRIPTS/"
    for lib in "$SCRIPTS_SRC"/lib/*.sh; do
        [[ "${lib##*/}" == weekly_gemma.sh ]] || cp "$lib" "$SCRIPTS/lib/"
    done
    cp "$HARNESS_DIR/fakes/weekly_gemma.sh" "$SCRIPTS/lib/weekly_gemma.sh"
}

install_backends() {
    mkdir -p "$IE/outputs/search" "$IE/outputs/filtering" "$IE/outputs/extraction" \
        "$KGC/scripts" "$KGC/release_notes" "$KGC/outputs/kg" \
        "$KGC/data/PreviousFAKG/$BASELINE_SNAPSHOT" "$REPO/infra/aws/scripts" \
        "$T/gemma_env/bin" "$T/weights" "$T/gemma" "$T/s3/outputs"
    cp "$SOURCE_REPO/backend/kgc/scripts/_lib.sh" "$KGC/scripts/"
    cp "$HARNESS_DIR/fakes/sync-outputs-to-s3.sh" "$HARNESS_DIR/fakes/publish-bundle.sh" "$KGC/scripts/"
    cp "$HARNESS_DIR/fakes/run-data-load.sh" "$REPO/infra/aws/scripts/"
    chmod +x "$KGC/scripts"/*.sh "$REPO/infra/aws/scripts"/*.sh
    echo "# Summary v4.17" > "$KGC/release_notes/SUMMARY-v4.17.md"
    echo "old" > "$KGC/data/PreviousFAKG/$BASELINE_SNAPSHOT/entities.parquet"
    printf '%s' "$BASELINE_SNAPSHOT" > "$T/s3/outputs/LATEST"
    printf '#!/usr/bin/env bash\nexit 0\n' > "$T/gemma_env/bin/python"
    printf '#!/usr/bin/env bash\necho "$*" >> "%s"\n' "$T/alert_cmd.log" > "$T/record_alert"
    chmod +x "$T/gemma_env/bin/python" "$T/record_alert"
    : > "$T/gemma/jobs"
    echo 5000 > "$T/gemma/next_id"
    : > "$T/calls.log"
}

export_test_env() {
    export FAKE_REPO="$REPO" CALLS="$T/calls.log" FAKE_S3="$T/s3" FAKE_GEMMA_DIR="$T/gemma"
    export WEEKLY_STATE_FILE="$SCRIPTS/.weekly-state" WEEKLY_LOCK_FILE="$SCRIPTS/.pipeline-weekly.lock"
    export WEEKLY_TODAY=2026_12_18 WEEKLY_ALERT_LOG="$T/alerts.log" WEEKLY_ALERT_CMD="$T/record_alert"
    export NCBI_EMAIL=test@example.org NCBI_API_KEY=test GOOGLE_API_KEY=test ANTHROPIC_API_KEY=test
    export GEMMA_ENV="$T/gemma_env" GEMMA_MODEL_DIR="$T/weights" TMPDIR="$T/tmp"
    mkdir -p "$TMPDIR"
    unset WEEKLY_ALERT_AFTER WEEKLY_STALL_HOURS WEEKLY_ALERT_TIMEOUT FAKE_UV_FAIL FAKE_IE_SENTENCES \
        FAKE_KG_CONTENT FAKE_REPORT_RC FAKE_SYNC_VERSION FAKE_SYNC_RC FAKE_BUNDLE_RC FAKE_RDS_RC \
        FAKE_UV_SIGNAL FAKE_UV_SIGNAL_AT
}

# ---------------------------------------------------------------------------
# Week fixtures
# ---------------------------------------------------------------------------
# write_state [KEY=value...] — a week of 2026_12_18 / v4.18 with overrides.
write_state() {
    local -A s=([RUN_DATE]=2026_12_18 [VERSION]=v4.18 [STATE]=STARTED [GEMMA_JOB]=""
                [S3_VERSION]="" [FAILURES]=0)
    local kv
    for kv in "$@"; do s[${kv%%=*}]="${kv#*=}"; done
    printf 'RUN_DATE=%s\nVERSION=%s\nSTATE=%s\nGEMMA_JOB=%s\nS3_VERSION=%s\nFAILURES=%s\n' \
        "${s[RUN_DATE]}" "${s[VERSION]}" "${s[STATE]}" "${s[GEMMA_JOB]}" "${s[S3_VERSION]}" \
        "${s[FAILURES]}" > "$WEEKLY_STATE_FILE"
}

# seed_outputs STATE [RUN_DATE] [VERSION] — what the steps up to STATE leave.
seed_outputs() {
    local state="$1" date="${2:-2026_12_18}" version="${3:-v4.18}" i
    local order=(STARTED IE_DONE GEMMA_QUEUED GEMMA_DONE KGC_DONE NOTES_DONE S3_SYNCED RDS_LOADED)
    for i in "${!order[@]}"; do [[ "${order[$i]}" == "$state" ]] && break; done
    if (( i >= 1 )); then
        mkdir -p "$IE/outputs/search/$date" "$IE/outputs/filtering/$date/filtered_sentences"
        printf 'pmcid\tsentence\nPMC1\ts1\n' \
            > "$IE/outputs/filtering/$date/filtered_sentences/information_extraction_input.tsv"
    fi
    if (( i >= 3 )); then
        mkdir -p "$IE/outputs/extraction/$date"
        echo '[]' > "$IE/outputs/extraction/$date/extraction_predicted.json"
    fi
    if (( i >= 4 )); then
        echo "entities build" > "$KGC/outputs/kg/entities.parquet"
        echo "triplets build" > "$KGC/outputs/kg/triplets.parquet"
    fi
    if (( i >= 5 )); then echo "# Summary $version" > "$KGC/release_notes/SUMMARY-$version.md"; fi
    if (( i >= 6 )); then
        mkdir -p "$KGC/data/PreviousFAKG/20261218T150000Z"
        cp "$KGC/outputs/kg"/*.parquet "$KGC/data/PreviousFAKG/20261218T150000Z/"
        printf '%s' 20261218T150000Z > "$T/s3/outputs/LATEST"
    fi
}

state_value() {
    sed -n "s/^$1=//p" "$WEEKLY_STATE_FILE"
}

# DRIVER_INPUT, if set, is the driver's stdin (answers to prompts). Every run
# must leave no temp file behind, in TMPDIR or next to the state file.
run_driver() {
    set +e
    # The outer stderr only carries bash's "Killed" report for SIGKILL tests.
    (printf '%s' "${DRIVER_INPUT:-}" | bash "$SCRIPTS/run_weekly.sh" "$@" >"$T/stdout" 2>"$T/stderr") \
        2>/dev/null
    RC=$?
    set -e
    assert_no_temp_files
}

assert_no_temp_files() {
    local leftovers
    leftovers="$(ls -A "$TMPDIR"; ls -d "$WEEKLY_STATE_FILE".tmp.* 2>/dev/null || true)"
    [[ -z "$leftovers" ]] || fail "temp files left behind: $leftovers"
}

# ---------------------------------------------------------------------------
# Asserts — print the driver's stderr on failure
# ---------------------------------------------------------------------------
fail() {
    echo "    FAIL: $*" >&2
    if [[ -s "$T/stderr" ]]; then sed 's/^/    | /' "$T/stderr" | tail -n 25 >&2; fi
    exit 1
}

assert_eq() { [[ "$1" == "$2" ]] || fail "${3:-value}: expected '$2', got '$1'"; }
assert_rc() { assert_eq "$RC" "$1" "exit status"; }
assert_state() { assert_eq "$(state_value "$1")" "$2" "state $1"; }
assert_called() { grep -qF -- "$1" "$CALLS" || fail "expected a call matching '$1'"; }
assert_not_called() { ! grep -qF -- "$1" "$CALLS" || fail "unexpected call matching '$1'"; }
assert_calls() { assert_eq "$(grep -cF -- "$1" "$CALLS" || true)" "$2" "number of calls '$1'"; }
assert_no_calls() { [[ ! -s "$CALLS" ]] || fail "expected no calls, got: $(head -n 3 "$CALLS")"; }
assert_file() { [[ -e "$1" ]] || fail "missing $1"; }
assert_no_file() { [[ ! -e "$1" ]] || fail "unexpected $1"; }
assert_alert() { grep -qF -- "$1" "$T/alerts.log" 2>/dev/null || fail "expected an alert matching '$1'"; }
assert_no_alert() { [[ ! -s "$T/alerts.log" ]] || fail "unexpected alert: $(cat "$T/alerts.log")"; }
assert_log() { grep -qF -- "$1" "$T/stderr" || fail "expected log output matching '$1'"; }
assert_no_log() { ! grep -qF -- "$1" "$T/stderr" || fail "unexpected log output matching '$1'"; }

# Remembers the state file; every write replaces it (atomic mv), so an
# unchanged inode plus unchanged bytes means it was never written.
snapshot_state() {
    cp "$WEEKLY_STATE_FILE" "$T/state.before"
    stat -c %i "$WEEKLY_STATE_FILE" > "$T/state.inode"
}
assert_state_unchanged() {
    cmp -s "$WEEKLY_STATE_FILE" "$T/state.before" || fail "state file changed: $(cat "$WEEKLY_STATE_FILE")"
    assert_eq "$(stat -c %i "$WEEKLY_STATE_FILE")" "$(cat "$T/state.inode")" "state file inode"
}

# ---------------------------------------------------------------------------
# Runner
# ---------------------------------------------------------------------------
# run_test FUNCTION [ARGS...] — fresh tree per test; KEEP_TMP=1 keeps it.
run_test() {
    local rc name="${*//$'\n'/\\n}"
    set +e
    (
        set -e
        T=""
        if [[ -z "${KEEP_TMP:-}" ]]; then trap 'if [[ -n "$T" ]]; then rm -rf "$T"; fi' EXIT; fi
        make_tree
        "$@"
    )
    rc=$?
    set -e
    if [[ "$rc" -eq 0 ]]; then
        TESTS_PASSED=$((TESTS_PASSED + 1))
        echo "ok   - $name"
    else
        TESTS_FAILED=$((TESTS_FAILED + 1))
        echo "FAIL - $name"
    fi
}

finish_tests() {
    echo "$(basename "$0"): $TESTS_PASSED passed, $TESTS_FAILED failed"
    [[ "$TESTS_FAILED" -eq 0 ]]
}
