#!/usr/bin/env bash
# Gemma 4 extraction on SLURM for run_weekly.sh: submit the week's job, find,
# wait for or cancel it, and write the marker for a week with no sentences.
# Sourced, never run. The caller sets IE_DIR, LOG_DIR and log() (stderr only).
#
# Functions print on stdout only their documented value: the caller keeps it in
# a state file loaded with `source`, so any stray line would be executed.
# Status 2 always means squeue/scancel failed or the queue is ambiguous, never
# "not listed". Errexit is off inside `f && st=0 || st=$?` and `$(f)`, so every
# step checks its own status instead of relying on `set -e`.
#
# The job goes straight into the SLURM queue and checks GPU memory itself once
# it holds the GPUs: checking before submitting let other users' queued jobs
# take every GPU that freed up, which starved the Dec 4/11/18 2026 runs.

# ---------------------------------------------------------------------------
# Settings — each overridable from the environment
# ---------------------------------------------------------------------------
: "${GEMMA_ENV:=/mnt/share/kaichixie/miniconda3/envs/gemma4_infer}"
: "${GEMMA_MODEL_DIR:=/mnt/share/kaichixie/model_weights/gemma-4-31B-it}"
: "${GEMMA_MODEL_NAME:=gemma-4-31B-it}"
: "${GEMMA_PARTITION:=aifshpc1}"
: "${GEMMA_GPUS:=4}"
: "${GPU_FREE_MIB:=2000}"         # a GPU using less memory than this is free
: "${GPU_WAIT_INTERVAL:=120}"     # seconds between in-job GPU checks
: "${GEMMA_GPU_WAIT_MAX:=21600}"  # in-job GPU wait before the job exits 75
: "${GEMMA_POLL_INTERVAL:=300}"   # seconds between squeue checks in gemma_wait
: "${GEMMA_WAIT_MAX:=72000}"      # gemma_wait returns 3 after this long
: "${GEMMA_CANCEL_WAIT:=300}"     # gemma_cancel waits this long for the job to go
# IE_PYTHON defaults to $IE_DIR/.venv/bin/python when used (_gemma_ie_python):
# IE_DIR may be set only after this file is sourced.

# ---------------------------------------------------------------------------
# The week's files
# ---------------------------------------------------------------------------
# Counts rows with the runner's own pandas read: the empty-week decision must
# agree with it, and a line count differs on tab-only rows and quoted newlines.
gemma_input_sentences() {
    local input ie_python count
    input="$(_gemma_input_path "$1")"
    ie_python="$(_gemma_ie_python)"
    if [[ ! -f "$input" ]]; then
        log "ERROR: Gemma input missing: $input"
        return 1
    fi
    # -I: neither PYTHONPATH nor the current directory can shadow pandas.
    if ! count="$("$ie_python" -I -c \
        'import sys, pandas as pd; print(len(pd.read_csv(sys.argv[1], sep="\t", dtype=str, keep_default_na=False)))' \
        "$input")" || [[ ! "$count" =~ ^[0-9]+$ ]]; then
        log "ERROR: cannot count the sentences in $input with $ie_python"
        return 1
    fi
    printf '%s\n' "$count"
}

gemma_extraction_done() {
    [[ -f "$(_gemma_out_dir "$1")/extraction_predicted.json" ]]
}

gemma_write_empty_marker() {
    local run_date="$1" out_dir chunk count script
    _gemma_check_date "$run_date" || return 1
    out_dir="$(_gemma_out_dir "$run_date")"
    if ! chunk="$(_gemma_first_chunk "$out_dir")"; then
        log "ERROR: cannot list $out_dir"
        return 1
    fi
    if [[ -e "$out_dir/extraction_predicted.json" || -n "$chunk" ]]; then
        log "ERROR: $out_dir already holds Gemma output — not writing an empty marker over it."
        return 1
    fi
    count="$(gemma_input_sentences "$run_date")" || return 1
    if [[ "$count" != 0 ]]; then
        log "ERROR: $run_date has $count sentences to extract — not an empty week."
        return 1
    fi
    log "No sentences for $run_date — writing the empty extraction marker (no GPU, no SLURM)."
    script="$(_gemma_script_setup "$run_date" "" && _gemma_script_empty_runner && _gemma_script_finalize)" \
        || return 1
    if ! bash -c "$script" >>"$LOG_DIR/ie.log" 2>&1; then
        log "ERROR: empty extraction marker failed; end of $LOG_DIR/ie.log:"$'\n'"$(tail -n 25 "$LOG_DIR/ie.log" | sed 's/^/    /')"
        return 1
    fi
    log "Empty extraction marker written: $out_dir/extraction_predicted.json"
}

gemma_failure_log() {
    local err_log="$LOG_DIR/gemma_${1:-}.err"
    if [[ ! -f "$err_log" ]]; then
        log "No Gemma error log at $err_log."
        return 0
    fi
    { tail -n 25 "$err_log" | sed 's/^/    /'; } || true
}

# ---------------------------------------------------------------------------
# SLURM queue
# ---------------------------------------------------------------------------
gemma_find_job() {
    local name="gemma4-ie-$1" queue ids
    queue="$(_gemma_queue)" || return 2
    ids="$(awk -F'|' -v name="$name" '$3 == name { print $1 }' <<<"$queue")" || return 2
    if [[ "$ids" == *$'\n'* ]]; then
        log "ERROR: several SLURM jobs named $name are queued ($(tr '\n' ' ' <<<"$ids")) — expected at most one."
        return 2
    fi
    [[ -z "$ids" ]] || printf '%s\n' "$ids"
}

gemma_job_active() {
    local state
    [[ -n "${1:-}" ]] || return 1
    state="$(_gemma_job_state "$1")" || return 2
    [[ -n "$state" ]]
}

gemma_submit() {
    local run_date="$1" sbatch_file="$LOG_DIR/gemma.sbatch" site out job_id
    _gemma_check_date "$run_date" || return 1
    _gemma_check_ints GEMMA_GPUS GPU_FREE_MIB GPU_WAIT_INTERVAL GEMMA_GPU_WAIT_MAX || return 1
    if (( GEMMA_GPUS < 1 )); then
        log "ERROR: GEMMA_GPUS must be at least 1."
        return 1
    fi
    _gemma_check_job_inputs "$run_date" || return 1
    if ! site="$("$GEMMA_ENV/bin/python" -c 'import sysconfig; print(sysconfig.get_paths()["purelib"])')"; then
        log "ERROR: cannot read the site-packages path of the Gemma env $GEMMA_ENV"
        return 1
    fi
    if ! _gemma_write_sbatch "$run_date" "$site" >"$sbatch_file"; then
        log "ERROR: cannot write $sbatch_file"
        return 1
    fi
    if ! out="$(sbatch --parsable "$sbatch_file")"; then
        log "ERROR: sbatch rejected $sbatch_file"
        return 1
    fi
    # --parsable prints "id" or "id;cluster"; anything else must not reach the
    # caller's state file.
    if [[ ! "$out" =~ ^[0-9]+(;.*)?$ ]]; then
        log "ERROR: sbatch printed '$out' instead of a job ID."
        return 1
    fi
    job_id="${out%%;*}"
    log "Submitted Gemma job $job_id (gemma4-ie-$run_date, $GEMMA_GPUS GPUs on $GEMMA_PARTITION)."
    printf '%s\n' "$job_id"
}

gemma_wait() {
    local job_id="${1:-}" started=$SECONDS failures=0 state seen="" next_note=0 st
    local note_every=3600  # a progress line on every state change, else hourly
    [[ -n "$job_id" ]] || return 0
    _gemma_check_ints GEMMA_POLL_INTERVAL GEMMA_WAIT_MAX || return 2
    log "Waiting for Gemma job $job_id (squeue every ${GEMMA_POLL_INTERVAL}s, up to ${GEMMA_WAIT_MAX}s)."
    while :; do
        state="$(_gemma_job_state "$job_id")" && st=0 || st=$?
        if (( st != 0 )); then
            failures=$((failures + 1))
            log "WARN: squeue failed while waiting for Gemma job $job_id ($failures/5 in a row)."
            if (( failures >= 5 )); then
                log "ERROR: squeue keeps failing — stopped waiting for Gemma job $job_id (left alone)."
                return 2
            fi
        elif [[ -z "$state" ]]; then
            log "Gemma job $job_id left the queue after $((SECONDS - started))s."
            return 0
        else
            failures=0
            if [[ "$state" != "$seen" ]] || (( SECONDS - started >= next_note )); then
                log "  Gemma job $job_id: $state ($((SECONDS - started))s)."
                seen="$state"
                next_note=$((SECONDS - started + note_every))
            fi
            if (( SECONDS - started >= GEMMA_WAIT_MAX )); then
                log "Gemma job $job_id still $state after ${GEMMA_WAIT_MAX}s — leaving it queued."
                return 3
            fi
        fi
        sleep "$GEMMA_POLL_INTERVAL" || return 2
    done
}

gemma_cancel() {
    local job_id="${1:-}" run_date="${2:-}" queue record listed_id state name started poll=5
    [[ -n "$job_id" ]] || return 0
    _gemma_check_ints GEMMA_POLL_INTERVAL GEMMA_CANCEL_WAIT || return 2
    queue="$(_gemma_queue)" || return 2
    record="$(awk -F'|' -v id="$job_id" '$1 == id { print; exit }' <<<"$queue")" || return 2
    if [[ -z "$record" ]]; then
        log "Gemma job $job_id is not queued — nothing to cancel."
        return 0
    fi
    IFS='|' read -r listed_id state name <<<"$record"
    if [[ "$name" != "gemma4-ie-$run_date" ]]; then
        log "ERROR: job $listed_id is '$name', not gemma4-ie-$run_date — not cancelling it."
        return 2
    fi
    if ! scancel "$job_id"; then
        log "ERROR: scancel $job_id failed."
        return 2
    fi
    log "Cancelled Gemma job $job_id ($state); waiting up to ${GEMMA_CANCEL_WAIT}s for it to leave the queue."
    # A cancelled job leaves within seconds; a full poll interval is too coarse.
    if (( GEMMA_POLL_INTERVAL < poll )); then poll=$GEMMA_POLL_INTERVAL; fi
    started=$SECONDS
    while :; do
        state="$(_gemma_job_state "$job_id")" || return 2
        [[ -n "$state" ]] || return 0
        if (( SECONDS - started >= GEMMA_CANCEL_WAIT )); then
            log "ERROR: Gemma job $job_id still $state ${GEMMA_CANCEL_WAIT}s after scancel."
            return 2
        fi
        sleep "$poll" || return 2
    done
}

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
_gemma_input_path() { printf '%s\n' "$IE_DIR/outputs/filtering/$1/filtered_sentences/information_extraction_input.tsv"; }
_gemma_out_dir() { printf '%s\n' "$IE_DIR/outputs/extraction/$1"; }
_gemma_ie_python() { printf '%s\n' "${IE_PYTHON:-$IE_DIR/.venv/bin/python}"; }

# RUN_DATE goes into paths and into a generated script: accept only the format.
_gemma_check_date() {
    [[ "$1" =~ ^[0-9]{4}_[0-9]{2}_[0-9]{2}$ ]] && return 0
    log "ERROR: RUN_DATE must be YYYY_MM_DD, got '$1'."
    return 1
}

# Settings feed arithmetic and sleep: a typo must fail loudly, not spin or skip.
# No leading zeros: bash arithmetic reads 08 as bad octal and 010 as 8.
_gemma_check_ints() {
    local name
    for name in "$@"; do
        [[ "${!name}" =~ ^(0|[1-9][0-9]*)$ ]] && continue
        log "ERROR: $name must be a non-negative integer, got '${!name}'."
        return 1
    done
}

# Fail at submit time rather than hours later, once the job finally starts.
_gemma_check_job_inputs() {
    local input ie_python
    input="$(_gemma_input_path "$1")"
    ie_python="$(_gemma_ie_python)"
    [[ -f "$input" ]] || { log "ERROR: Gemma input missing: $input"; return 1; }
    [[ -x "$GEMMA_ENV/bin/python" ]] || { log "ERROR: Gemma env missing: $GEMMA_ENV"; return 1; }
    [[ -d "$GEMMA_MODEL_DIR" ]] || { log "ERROR: Gemma weights missing: $GEMMA_MODEL_DIR"; return 1; }
    [[ -x "$ie_python" ]] || { log "ERROR: IE python missing: $ie_python"; return 1; }
}

# find, not a glob: IE_DIR may contain glob characters such as [ ]. -H looks
# inside a week folder that is itself a symlink to a directory.
_gemma_first_chunk() {
    [[ -d "$1" ]] || return 0
    find -H "$1" -maxdepth 1 -name 'chunk_*.tsv' -print -quit
}

# Prints "id|state|name" per listed job of this user. Not `squeue -j ID`: it
# exits 1 once SLURM purges a finished job, which would read as an error.
_gemma_queue() {
    local queue rc
    queue="$(squeue --me --noheader --format='%i|%T|%j')" && rc=0 || rc=$?
    if (( rc != 0 )); then
        log "squeue failed (exit $rc)."
        return 2
    fi
    printf '%s\n' "$queue"
}

# Prints the job's queue state (e.g. PENDING), or nothing if it is not listed.
_gemma_job_state() {
    local queue
    queue="$(_gemma_queue)" || return 2
    awk -F'|' -v id="$1" '$1 == id { print $2; exit }' <<<"$queue"
}

source "$(dirname "${BASH_SOURCE[0]}")/weekly_gemma_job.sh"
