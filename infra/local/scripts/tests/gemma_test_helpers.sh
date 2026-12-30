#!/usr/bin/env bash
# Shared harness for test_weekly_gemma*.sh (sourced; not a test itself).
#
# Everything runs in a mktemp sandbox with stub SLURM / GPU / AWS / uv commands
# first on PATH, and the harness aborts before any test if one of them would
# resolve anywhere else. Each test function runs in a subshell with a fresh
# case directory (IE_DIR, LOG_DIR, stub state) and the library sourced anew.

set -euo pipefail

# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------
HELPERS_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
GEMMA_LIB="$HELPERS_DIR/../lib/weekly_gemma.sh"
WORKTREE_IE_SRC="$(cd "$HELPERS_DIR/../../../../backend/ie/src" && pwd)"
export REAL_IE_PYTHON=/mnt/share/kaichixie/FA_monorepo/foodatlas/backend/ie/.venv/bin/python
GUARDED_COMMANDS=(aws sbatch srun salloc squeue scancel scontrol nvidia-smi uv)
RUN_DATE=2026_12_18
JOB_NAME="gemma4-ie-$RUN_DATE"

SANDBOX="$(mktemp -d)"
trap 'rm -rf "$SANDBOX"' EXIT
STUB_BIN="$SANDBOX/stub-bin"
TEMPLATES="$SANDBOX/templates"
TESTS_RUN=0
TESTS_FAILED=0

# ---------------------------------------------------------------------------
# Isolation: no AWS credentials, no bytecode written into the worktree
# ---------------------------------------------------------------------------
export AWS_CONFIG_FILE=/dev/null AWS_SHARED_CREDENTIALS_FILE=/dev/null
export AWS_PROFILE=none PUBLISH_AWS_PROFILE=none
unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN
export PYTHONDONTWRITEBYTECODE=1

# ---------------------------------------------------------------------------
# Stub commands
# ---------------------------------------------------------------------------
mkdir -p "$STUB_BIN" "$TEMPLATES"

# squeue / nvidia-smi play back $STUB_STATE/<name>.script, one line per call
# (the last line repeats): FAIL exits 1, HANG never answers, otherwise ';'
# separates output lines.
cat >"$STUB_BIN/squeue" <<'EOF'
#!/usr/bin/env bash
name="${0##*/}"
printf '%s %s\n' "$name" "$*" >>"$STUB_STATE/calls.log"
# Like the real squeue once SLURM has purged a finished job's record.
if [[ "$name" == squeue && ( " $* " == *" -j"* || " $* " == *" --jobs"* ) ]]; then
    echo "slurm_load_jobs error: Invalid job id specified" >&2
    exit 1
fi
if [[ "$name" == squeue && ( " $* " == *" -t"* || " $* " == *" --states"* ) ]]; then
    echo "squeue stub: no state filter — 'all' would list finished jobs for MinJobAge" >&2
    exit 1
fi
script="$STUB_STATE/$name.script"
[[ -f "$script" ]] || { echo "$name stub: no script" >&2; exit 97; }
calls=$(( $(cat "$STUB_STATE/$name.count" 2>/dev/null || echo 0) + 1 ))
echo "$calls" >"$STUB_STATE/$name.count"
total=$(wc -l <"$script")
line="$(sed -n "$(( calls < total ? calls : total ))p" "$script")"
[[ "$line" != FAIL ]] || { echo "$name stub: scripted failure" >&2; exit 1; }
[[ "$line" != HANG ]] || exec sleep 30
[[ -z "$line" ]] || tr ';' '\n' <<<"$line"
EOF
cp "$STUB_BIN/squeue" "$STUB_BIN/nvidia-smi"

cat >"$STUB_BIN/sbatch" <<'EOF'
#!/usr/bin/env bash
printf 'sbatch %s\n' "$*" >>"$STUB_STATE/calls.log"
rc="$(cat "$STUB_STATE/sbatch.rc" 2>/dev/null || echo 0)"
[[ "$rc" == 0 ]] || { echo "sbatch: error: stub rejection" >&2; exit "$rc"; }
if [[ -f "$STUB_STATE/sbatch.out" ]]; then cat "$STUB_STATE/sbatch.out"; else echo 4242; fi
EOF

cat >"$STUB_BIN/scancel" <<'EOF'
#!/usr/bin/env bash
printf 'scancel %s\n' "$*" >>"$STUB_STATE/calls.log"
exit "$(cat "$STUB_STATE/scancel.rc" 2>/dev/null || echo 0)"
EOF

# timeout: recorded, then the real one with 1 s so a hang test stays fast.
{
    echo '#!/usr/bin/env bash'
    echo 'printf "timeout %s\n" "$*" >>"$STUB_STATE/calls.log"'
    echo 'shift'
    printf 'exec %q 1 "$@"\n' "$(command -v timeout)"
} >"$STUB_BIN/timeout"

for cmd in aws srun salloc scontrol uv; do
    cat >"$STUB_BIN/$cmd" <<'EOF'
#!/usr/bin/env bash
printf '%s %s\n' "${0##*/}" "$*" >>"$STUB_STATE/calls.log"
echo "${0##*/} stub: must never be called by these tests" >&2
exit 99
EOF
done
chmod +x "$STUB_BIN"/*
export PATH="$STUB_BIN:$PATH"

for cmd in "${GUARDED_COMMANDS[@]}"; do
    resolved="$(command -v "$cmd" || true)"
    if [[ "$resolved" != "$STUB_BIN/$cmd" ]]; then
        echo "ABORT: '$cmd' resolves to '${resolved:-nothing}', not the stub in $STUB_BIN" >&2
        exit 1
    fi
done

# ---------------------------------------------------------------------------
# Fake interpreters (copied into each case)
# ---------------------------------------------------------------------------
# Gemma-env python: answers the site-packages probe (FAKE_SITE_PROBE=ok|fail)
# and stands in for the vLLM runner (FAKE_RUNNER=ok|fail|no-output|
# partial-then-fail: the real runner rewrites its .tsv after every chunk).
cat >"$TEMPLATES/gemma_python" <<'EOF'
#!/usr/bin/env bash
if [[ "${1:-}" == -c ]]; then
    [[ "${FAKE_SITE_PROBE:-ok}" == ok ]] || { echo "fake probe failure" >&2; exit 1; }
    echo "$FAKE_SITE"
    exit 0
fi
printf 'gemma-python cwd=%s cuda=%s pythonpath=%s\n' \
    "$PWD" "${CUDA_VISIBLE_DEVICES-<unset>}" "${PYTHONPATH-<unset>}" >>"$STUB_STATE/calls.log"
printf '%s\n' "$@" >"$STUB_STATE/runner.args"
out_dir=""
while (( $# )); do [[ "$1" == --output_dir ]] && out_dir="$2"; shift; done
case "${FAKE_RUNNER:-ok}" in
    ok) mkdir -p "$out_dir" && cp "$FAKE_RUNNER_TSV" "$out_dir/extraction_predicted.tsv" ;;
    no-output) mkdir -p "$out_dir" ;;
    partial-then-fail)
        mkdir -p "$out_dir" && cp "$FAKE_RUNNER_TSV" "$out_dir/extraction_predicted.tsv"
        echo "fake runner: crashed after chunk 0" >&2
        exit 1 ;;
    *) echo "fake runner: CUDA out of memory" >&2; exit 1 ;;
esac
EOF

# IE-venv python: the runner's empty path (FAKE_RUNNER=partial-then-fail
# crashes) and parse_predictions (FAKE_PARSE=ok|fail); parse records what was
# on disk when it ran. Sentence counts (`-I -c`) go to the real IE python.
cat >"$TEMPLATES/ie_python" <<'EOF'
#!/usr/bin/env bash
if [[ "${1:-}" == -I ]]; then
    echo "ie-count" >>"$STUB_STATE/calls.log"
    exec "$REAL_IE_PYTHON" "$@"
fi
module="${2:-}" input="" out_dir=""
printf 'ie-python %s cwd=%s pythonpath=%s\n' "$module" "$PWD" "${PYTHONPATH-<unset>}" >>"$STUB_STATE/calls.log"
while (( $# )); do
    [[ "$1" == --input_path ]] && input="$2"
    [[ "$1" == --output_dir ]] && out_dir="$2"
    shift
done
case "$module" in
    src.pipeline.extraction.gemma.runner)
        mkdir -p "$out_dir"
        printf 'pmcid\tsection\tmatched_query\tsentence\tprob\tresponse\n' >"$out_dir/extraction_predicted.tsv"
        [[ "${FAKE_RUNNER:-ok}" != partial-then-fail ]] || { echo "fake runner: crashed" >&2; exit 1; } ;;
    src.pipeline.extraction.parse_predictions)
        week="$(dirname "$(dirname "$input")")"
        seen() { [[ -e "$1" ]] && echo yes || echo no; }
        echo "parse-saw run_info=$(seen "$week/run_info.json") json=$(seen "$week/extraction_predicted.json")" \
            >>"$STUB_STATE/calls.log"
        json="${input//.tsv/.json}"
        if [[ "${FAKE_PARSE:-ok}" == ok ]]; then
            echo '{"0": {"pmcid": 1}}' >"$json"
            echo "parse-wrote-inode=$(stat -c %i "$json")" >>"$STUB_STATE/calls.log"
        else
            printf '{"0": {' >"$json"
            echo "fake parse: malformed row" >&2
            exit 1
        fi ;;
    *) echo "fake ie python: unexpected $*" >&2; exit 98 ;;
esac
EOF
chmod +x "$TEMPLATES"/*

# ---------------------------------------------------------------------------
# Per-test case
# ---------------------------------------------------------------------------
new_case() {
    CASE="$(mktemp -d "$SANDBOX/case.XXXXXX")"
    export IE_DIR="$CASE/ie" LOG_DIR="$CASE/logs" STUB_STATE="$CASE/stub-state"
    export GEMMA_ENV="$CASE/gemma_env" GEMMA_MODEL_DIR="$CASE/weights" IE_PYTHON="$CASE/ie_python"
    export FAKE_SITE="$CASE/poison-site" FAKE_RUNNER_TSV="$CASE/runner_output.tsv"
    export GPU_WAIT_INTERVAL=0 GEMMA_POLL_INTERVAL=0
    export GEMMA_GPU_WAIT_MAX=30 GEMMA_WAIT_MAX=30 GEMMA_CANCEL_WAIT=30
    unset GEMMA_MODEL_NAME GEMMA_PARTITION GEMMA_GPUS GPU_FREE_MIB PYTHONPATH CUDA_VISIBLE_DEVICES
    unset FAKE_RUNNER FAKE_PARSE FAKE_SITE_PROBE
    CALLS="$STUB_STATE/calls.log"
    OUT_DIR="$IE_DIR/outputs/extraction/$RUN_DATE"
    mkdir -p "$IE_DIR" "$LOG_DIR" "$STUB_STATE" "$GEMMA_ENV/bin" "$GEMMA_MODEL_DIR" "$FAKE_SITE/pandas"
    : >"$CALLS"
    cp "$TEMPLATES/gemma_python" "$GEMMA_ENV/bin/python"
    cp "$TEMPLATES/ie_python" "$IE_PYTHON"
    # The job's PYTHONPATH points here: a Python that inherits it can't import pandas.
    echo 'raise ImportError("PYTHONPATH leaked into the IE python")' >"$FAKE_SITE/pandas/__init__.py"
    printf '%s\t%s\t%s\t%s\t%s\t%s\n' \
        pmcid section matched_query sentence prob response \
        PMC123 RESULTS apple 'Apples contain quercetin (5 mg/g).' 0.98 '(apple, quercetin, 5 mg/g)' \
        PMC456 ABSTRACT kale 'Kale is green.' 0.51 'food,chemical,concentration' >"$FAKE_RUNNER_TSV"
}

# write_input DATE [ROW...] — the filtering output, header plus raw lines.
write_input() {
    local dir="$IE_DIR/outputs/filtering/$1/filtered_sentences"
    shift
    mkdir -p "$dir"
    printf 'pmcid\tsection\tmatched_query\tsentence\tanswer\n' >"$dir/information_extraction_input.tsv"
    (( $# == 0 )) || printf '%s\n' "$@" >>"$dir/information_extraction_input.tsv"
}

# script_stub NAME LINE... — what squeue / nvidia-smi print on successive calls.
script_stub() {
    local name="$1"
    shift
    printf '%s\n' "$@" >"$STUB_STATE/$name.script"
    rm -f "$STUB_STATE/$name.count"
}

# make_job — gemma.sbatch via gemma_submit (settings are baked in, so export
# them first); CALLS then holds only the job's own calls.
make_job() {
    write_input "$RUN_DATE" $'PMC1\tINTRO\tapple\tApples.\t0.9'
    gemma_submit "$RUN_DATE" >/dev/null || fail "gemma_submit failed"
    : >"$CALLS"
}

# run_job [clean] — the batch file under bash. "clean" passes only what the job
# may rely on (PATH, CUDA_VISIBLE_DEVICES) plus the stubs' own plumbing.
run_job() {
    local launcher=(bash)
    [[ "${1:-}" != clean ]] || launcher=(env -i "PATH=$STUB_BIN:/usr/bin:/bin" \
        "CUDA_VISIBLE_DEVICES=${CUDA_VISIBLE_DEVICES-}" "STUB_STATE=$STUB_STATE" \
        "FAKE_RUNNER_TSV=$FAKE_RUNNER_TSV" PYTHONDONTWRITEBYTECODE=1 bash)
    "${launcher[@]}" "$LOG_DIR/gemma.sbatch" >"$CASE/job.out" 2>"$CASE/job.err" && JOB_RC=0 || JOB_RC=$?
}

use_real_ie_code() {
    [[ -x "$REAL_IE_PYTHON" ]] || { fail "real IE python missing: $REAL_IE_PYTHON"; return 1; }
    ln -s "$WORKTREE_IE_SRC" "$IE_DIR/src"
    export IE_PYTHON="$REAL_IE_PYTHON"
}

# The real log() writes to stderr and pipeline.log, never stdout.
log() { echo "[log] $*" | tee -a "$LOG_DIR/pipeline.log" >&2; }

# ---------------------------------------------------------------------------
# Assertions — record failures and keep going
# ---------------------------------------------------------------------------
fail() { echo "$*" >>"$CASE/failures"; }
_at() { caller 1 | cut -d' ' -f1; }

assert_eq() { [[ "$1" == "$2" ]] || fail "line $(_at): ${3:-value}: expected '$2', got '$1'"; }
assert_file() { [[ -f "$1" ]] || fail "line $(_at): missing file $1"; }
assert_absent() { [[ ! -e "$1" ]] || fail "line $(_at): should not exist: $1"; }
assert_contains() { grep -qF -- "$2" "$1" || fail "line $(_at): $1 lacks '$2'"; }
assert_lacks() { ! grep -qF -- "$2" "$1" || fail "line $(_at): $1 has '$2'"; }
call_count() { grep -c "^$1 " "$CALLS" || true; }
assert_calls() { assert_eq "$(call_count "$1")" "$2" "calls to $1"; }
assert_no_calls() {
    local cmd
    for cmd in "$@"; do assert_eq "$(call_count "$cmd")" 0 "calls to $cmd"; done
}
assert_no_convert_dirs() {
    [[ -z "$(find "$OUT_DIR" -maxdepth 1 -name '.convert.*' 2>/dev/null)" ]] \
        || fail "line $(_at): temp convert dir left in $OUT_DIR"
}

# ---------------------------------------------------------------------------
# Runner
# ---------------------------------------------------------------------------
run_test() {
    local name="$1" rc
    new_case
    TESTS_RUN=$((TESTS_RUN + 1))
    set +e
    ( set -e; source "$GEMMA_LIB"; "$name" ) 2>"$CASE/stderr.log"
    rc=$?
    set -e
    if [[ $rc -eq 0 && ! -s "$CASE/failures" ]]; then
        echo "ok   $name"
        return 0
    fi
    TESTS_FAILED=$((TESTS_FAILED + 1))
    echo "FAIL $name (subshell exit $rc)"
    [[ ! -f "$CASE/failures" ]] || sed 's/^/    /' "$CASE/failures"
    echo "    --- stderr (last 20 lines):"
    tail -n 20 "$CASE/stderr.log" | sed 's/^/    /'
}

finish() {
    echo "$(basename "$0"): $TESTS_RUN tests, $TESTS_FAILED failed"
    (( TESTS_FAILED == 0 ))
}
