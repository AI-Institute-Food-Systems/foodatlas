#!/usr/bin/env bash
# Fake lib/weekly_gemma.sh for the driver unit tests: the Gemma library's
# functions with scripted behaviour and no SLURM. Every call except
# gemma_extraction_done is recorded in $CALLS. Scripted through files in
# $FAKE_GEMMA_DIR:
#   jobs        "<job ID> <RUN_DATE>" per job SLURM lists
#   next_id     ID the next gemma_submit prints (then incremented)
#   outcomes    one word per job that ends in gemma_wait, used in order:
#               ok (writes the week's extraction_predicted.json) or fail;
#               default ok
#   <func>.rc   forces that function's exit status (skips its behaviour)
#   <func>.out  forces that function's stdout (skips its behaviour)

: "${GEMMA_ENV:=/nonexistent/gemma_env}"
: "${GEMMA_MODEL_DIR:=/nonexistent/gemma_weights}"

_gemma_call() {
    echo "$*" >> "$CALLS"
}

# Prints $1's forced stdout and sets _GEMMA_RC; returns 1 if nothing is forced.
_gemma_forced() {
    local dir="$FAKE_GEMMA_DIR"
    [[ -f "$dir/$1.rc" || -f "$dir/$1.out" ]] || return 1
    _GEMMA_RC=0
    if [[ -f "$dir/$1.rc" ]]; then _GEMMA_RC="$(cat "$dir/$1.rc")"; fi
    if [[ -f "$dir/$1.out" ]]; then cat "$dir/$1.out"; fi
    return 0
}

_gemma_extraction() {
    echo "$IE_DIR/outputs/extraction/$1"
}

# Job $1 leaves the queue and ends with the next scripted outcome.
_gemma_finish() {
    local date outcome=""
    date="$(awk -v id="$1" '$1 == id { print $2 }' "$FAKE_GEMMA_DIR/jobs")"
    sed -i "/^$1 /d" "$FAKE_GEMMA_DIR/jobs"
    if [[ -s "$FAKE_GEMMA_DIR/outcomes" ]]; then
        outcome="$(head -n 1 "$FAKE_GEMMA_DIR/outcomes")"
        sed -i 1d "$FAKE_GEMMA_DIR/outcomes"
    fi
    if [[ -n "$date" && "${outcome:-ok}" == ok ]]; then
        mkdir -p "$(_gemma_extraction "$date")"
        echo '[]' > "$(_gemma_extraction "$date")/extraction_predicted.json"
    fi
}

gemma_input_sentences() {
    local tsv="$IE_DIR/outputs/filtering/$1/filtered_sentences/information_extraction_input.tsv"
    _gemma_call gemma_input_sentences "$1"
    _gemma_forced gemma_input_sentences && return "$_GEMMA_RC"
    [[ -f "$tsv" ]] || return 1
    tail -n +2 "$tsv" | grep -c . || true
}

gemma_extraction_done() {
    [[ -f "$(_gemma_extraction "$1")/extraction_predicted.json" ]]
}

gemma_write_empty_marker() {
    local dir
    dir="$(_gemma_extraction "$1")"
    _gemma_call gemma_write_empty_marker "$1"
    _gemma_forced gemma_write_empty_marker && return "$_GEMMA_RC"
    if [[ -f "$dir/extraction_predicted.json" ]] || compgen -G "$dir/chunk_*.tsv" >/dev/null; then
        return 1
    fi
    mkdir -p "$dir"
    : > "$dir/extraction_predicted.tsv"
    echo '{"model": "fake", "date": "'"$1"'"}' > "$dir/run_info.json"
    echo '[]' > "$dir/extraction_predicted.json"
}

gemma_find_job() {
    _gemma_call gemma_find_job "$1"
    _gemma_forced gemma_find_job && return "$_GEMMA_RC"
    awk -v date="$1" '$2 == date { print $1 }' "$FAKE_GEMMA_DIR/jobs"
}

gemma_job_active() {
    _gemma_call gemma_job_active "$1"
    _gemma_forced gemma_job_active && return "$_GEMMA_RC"
    [[ -n "$1" ]] && grep -q "^$1 " "$FAKE_GEMMA_DIR/jobs"
}

gemma_submit() {
    local id
    _gemma_call gemma_submit "$1"
    _gemma_forced gemma_submit && return "$_GEMMA_RC"
    id="$(cat "$FAKE_GEMMA_DIR/next_id")"
    echo $((id + 1)) > "$FAKE_GEMMA_DIR/next_id"
    echo "$id $1" >> "$FAKE_GEMMA_DIR/jobs"
    echo "$id"
}

gemma_wait() {
    _gemma_call gemma_wait "$1"
    _gemma_forced gemma_wait && return "$_GEMMA_RC"
    _gemma_finish "$1"
}

gemma_cancel() {
    _gemma_call gemma_cancel "$1" "$2"
    _gemma_forced gemma_cancel && return "$_GEMMA_RC"
    sed -i "/^$1 /d" "$FAKE_GEMMA_DIR/jobs"
}

gemma_failure_log() {
    _gemma_call gemma_failure_log "$1"
    echo "    fake error log of job $1"
}
