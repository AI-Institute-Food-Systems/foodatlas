#!/usr/bin/env bash
# gemma_input_sentences, gemma_extraction_done, gemma_write_empty_marker (fake
# IE python) and gemma_failure_log.
source "$(dirname "${BASH_SOURCE[0]}")/gemma_test_helpers.sh"

capture() { OUT="$("$@")" && RC=0 || RC=$?; }
snapshot() { [[ ! -d "$IE_DIR/outputs" ]] || find "$IE_DIR/outputs" -print | sort; }

# ---------------------------------------------------------------------------
# gemma_input_sentences / gemma_extraction_done
# ---------------------------------------------------------------------------
test_input_sentences_header_only_is_zero() {
    write_input "$RUN_DATE"
    capture gemma_input_sentences "$RUN_DATE"
    assert_eq "$RC" 0 "exit"
    assert_eq "$OUT" 0 "stdout"
}

test_input_sentences_ignores_blank_lines() {
    write_input "$RUN_DATE" "" $'PMC1\tINTRO\tapple\tApples.\t0.9' "   " $'\r' $'PMC2\tINTRO\tkale\tKale.\t0.8' ""
    capture gemma_input_sentences "$RUN_DATE"
    assert_eq "$RC" 0 "exit"
    assert_eq "$OUT" 2 "stdout"
}

test_input_sentences_missing_file_exits_1() {
    capture gemma_input_sentences "$RUN_DATE"
    assert_eq "$RC" 1 "exit"
    assert_eq "$OUT" "" "stdout"
}

test_input_sentences_unreadable_input_exits_1() {
    write_input "$RUN_DATE"
    : >"$IE_DIR/outputs/filtering/$RUN_DATE/filtered_sentences/information_extraction_input.tsv"
    capture gemma_input_sentences "$RUN_DATE"
    assert_eq "$RC" 1 "exit for a 0-byte file"
    assert_eq "$OUT" "" "stdout for a 0-byte file"
    write_input "$RUN_DATE"
    export IE_PYTHON="$CASE/no-such-python"
    capture gemma_input_sentences "$RUN_DATE"
    assert_eq "$RC" 1 "exit without an IE python"
    assert_eq "$OUT" "" "stdout without an IE python"
}

# Anything but a bare number would land in the caller's sourced state file.
test_input_sentences_rejects_extra_output_from_python() {
    write_input "$RUN_DATE"
    printf '#!/usr/bin/env bash\necho "FutureWarning: noise on stdout"\necho 0\n' >"$CASE/noisy_python"
    chmod +x "$CASE/noisy_python"
    export IE_PYTHON="$CASE/noisy_python"
    capture gemma_input_sentences "$RUN_DATE"
    assert_eq "$RC" 1 "exit"
    assert_eq "$OUT" "" "stdout"
}

test_extraction_done_needs_the_json() {
    capture gemma_extraction_done "$RUN_DATE"
    assert_eq "$RC" 1 "no output folder"
    mkdir -p "$OUT_DIR"
    touch "$OUT_DIR/extraction_predicted.tsv" "$OUT_DIR/chunk_0000000.tsv"
    capture gemma_extraction_done "$RUN_DATE"
    assert_eq "$RC" 1 "only the .tsv"
    echo '{}' >"$OUT_DIR/extraction_predicted.json"
    capture gemma_extraction_done "$RUN_DATE"
    assert_eq "$RC" 0 "with the .json"
    assert_eq "$OUT" "" "stdout"
}

# ---------------------------------------------------------------------------
# gemma_write_empty_marker
# ---------------------------------------------------------------------------
# expect_refusal [RUN_DATE] — exit 1, outputs unchanged, no tool called.
expect_refusal() {
    local before
    before="$(snapshot)"
    capture gemma_write_empty_marker "${1:-$RUN_DATE}"
    assert_eq "$RC" 1 "exit"
    assert_eq "$OUT" "" "stdout"
    assert_eq "$(snapshot)" "$before" "outputs tree"
    assert_no_calls sbatch nvidia-smi uv squeue ie-python gemma-python
}

test_empty_marker_refuses_an_existing_json() {
    write_input "$RUN_DATE"
    mkdir -p "$OUT_DIR"
    echo '{"0": {}}' >"$OUT_DIR/extraction_predicted.json"
    expect_refusal
    assert_eq "$(cat "$OUT_DIR/extraction_predicted.json")" '{"0": {}}' "existing json"
}

test_empty_marker_refuses_existing_chunks() {
    write_input "$RUN_DATE"
    mkdir -p "$OUT_DIR"
    touch "$OUT_DIR/chunk_0001000.tsv"
    expect_refusal
}

test_empty_marker_refuses_chunks_in_a_symlinked_week_folder() {
    write_input "$RUN_DATE"
    mkdir -p "$CASE/elsewhere" "$(dirname "$OUT_DIR")"
    touch "$CASE/elsewhere/chunk_0000000.tsv"
    ln -s "$CASE/elsewhere" "$OUT_DIR"
    expect_refusal
    assert_eq "$(ls -A "$CASE/elsewhere")" chunk_0000000.tsv "symlinked week folder"
}

test_empty_marker_refuses_a_week_folder_it_cannot_list() {
    write_input "$RUN_DATE"
    mkdir -p "$OUT_DIR"
    touch "$OUT_DIR/chunk_0000000.tsv"
    local before
    before="$(snapshot)"
    chmod 300 "$OUT_DIR"  # writable and enterable, not listable
    capture gemma_write_empty_marker "$RUN_DATE"
    chmod 700 "$OUT_DIR"
    assert_eq "$RC" 1 "exit"
    assert_eq "$OUT" "" "stdout"
    assert_eq "$(snapshot)" "$before" "outputs tree"
    assert_contains "$LOG_DIR/pipeline.log" "cannot list"
    assert_no_calls ie-count ie-python gemma-python sbatch nvidia-smi uv
}

test_empty_marker_refuses_a_week_with_sentences() {
    write_input "$RUN_DATE" $'PMC1\tINTRO\tapple\tApples.\t0.9'
    expect_refusal
}

test_empty_marker_refuses_missing_input_and_bad_date() {
    expect_refusal
    write_input "$RUN_DATE"
    expect_refusal "../$RUN_DATE"
}

test_empty_marker_writes_all_three_files_json_last() {
    write_input "$RUN_DATE" ""
    export PYTHONPATH=/leaked/gemma/site
    capture gemma_write_empty_marker "$RUN_DATE"
    assert_eq "$RC" 0 "exit"
    assert_eq "$OUT" "" "stdout"
    assert_file "$OUT_DIR/extraction_predicted.tsv"
    assert_eq "$(cat "$OUT_DIR/run_info.json")" \
        $'{\n  "model": "gemma-4-31B-it",\n  "date": "2026_12_18"\n}' "run_info.json"
    assert_file "$OUT_DIR/extraction_predicted.json"
    assert_contains "$CALLS" "ie-python src.pipeline.extraction.gemma.runner cwd=$IE_DIR pythonpath=<unset>"
    assert_contains "$CALLS" "ie-python src.pipeline.extraction.parse_predictions cwd=$IE_DIR pythonpath=<unset>"
    assert_contains "$CALLS" "parse-saw run_info=yes json=no"
    assert_no_calls sbatch nvidia-smi uv squeue gemma-python
    assert_no_convert_dirs
}

# A first attempt that died after the runner: .tsv and run_info.json, no .json.
test_empty_marker_retries_after_a_partial_attempt() {
    write_input "$RUN_DATE"
    mkdir -p "$OUT_DIR/.convert.abc123"
    printf 'pmcid\tsection\tmatched_query\tsentence\tprob\tresponse\n' >"$OUT_DIR/extraction_predicted.tsv"
    cp "$OUT_DIR/extraction_predicted.tsv" "$OUT_DIR/.convert.abc123/"
    echo '{"model": "stale"}' >"$OUT_DIR/run_info.json"
    capture gemma_write_empty_marker "$RUN_DATE"
    assert_eq "$RC" 0 "exit"
    assert_file "$OUT_DIR/extraction_predicted.json"
    assert_contains "$OUT_DIR/run_info.json" '"model": "gemma-4-31B-it"'
}

# compgen -G would read the directory part as a pattern: ie[1] matches "ie1".
test_empty_marker_handles_glob_characters_in_ie_dir() {
    export IE_DIR="$CASE/ie[1]"
    OUT_DIR="$IE_DIR/outputs/extraction/$RUN_DATE"
    write_input "$RUN_DATE"
    mkdir -p "$OUT_DIR"
    touch "$OUT_DIR/chunk_0000000.tsv"
    expect_refusal
    rm "$OUT_DIR/chunk_0000000.tsv"
    capture gemma_write_empty_marker "$RUN_DATE"
    assert_eq "$RC" 0 "exit once the chunk is gone"
    assert_file "$OUT_DIR/extraction_predicted.json"
}

test_empty_marker_runner_crash_leaves_no_json() {
    write_input "$RUN_DATE"
    export FAKE_RUNNER=partial-then-fail
    capture gemma_write_empty_marker "$RUN_DATE"
    assert_eq "$RC" 1 "exit"
    assert_file "$OUT_DIR/extraction_predicted.tsv"
    assert_absent "$OUT_DIR/extraction_predicted.json"
    assert_absent "$OUT_DIR/run_info.json"
    assert_lacks "$CALLS" "parse_predictions"
}

test_empty_marker_parse_failure_leaves_no_json() {
    write_input "$RUN_DATE"
    export FAKE_PARSE=fail
    capture gemma_write_empty_marker "$RUN_DATE"
    assert_eq "$RC" 1 "exit"
    assert_eq "$OUT" "" "stdout"
    assert_absent "$OUT_DIR/extraction_predicted.json"
    assert_no_convert_dirs
    assert_contains "$LOG_DIR/pipeline.log" "fake parse: malformed row"
}

# ---------------------------------------------------------------------------
# gemma_failure_log
# ---------------------------------------------------------------------------
test_failure_log_prints_last_25_lines_indented() {
    seq 1 30 | sed 's/^/err line /' >"$LOG_DIR/gemma_4242.err"
    capture gemma_failure_log 4242
    assert_eq "$RC" 0 "exit"
    assert_eq "$OUT" "$(seq 6 30 | sed 's/^/    err line /')" "stdout"
}

test_failure_log_missing_file_is_fine() {
    capture gemma_failure_log 4242
    assert_eq "$RC" 0 "exit"
    assert_eq "$OUT" "" "stdout"
    capture gemma_failure_log ""
    assert_eq "$RC" 0 "exit for an empty job ID"
}

run_test test_input_sentences_header_only_is_zero
run_test test_input_sentences_ignores_blank_lines
run_test test_input_sentences_missing_file_exits_1
run_test test_input_sentences_unreadable_input_exits_1
run_test test_input_sentences_rejects_extra_output_from_python
run_test test_extraction_done_needs_the_json
run_test test_empty_marker_refuses_an_existing_json
run_test test_empty_marker_refuses_existing_chunks
run_test test_empty_marker_refuses_chunks_in_a_symlinked_week_folder
run_test test_empty_marker_refuses_a_week_folder_it_cannot_list
run_test test_empty_marker_refuses_a_week_with_sentences
run_test test_empty_marker_refuses_missing_input_and_bad_date
run_test test_empty_marker_writes_all_three_files_json_last
run_test test_empty_marker_retries_after_a_partial_attempt
run_test test_empty_marker_handles_glob_characters_in_ie_dir
run_test test_empty_marker_runner_crash_leaves_no_json
run_test test_empty_marker_parse_failure_leaves_no_json
run_test test_failure_log_prints_last_25_lines_indented
run_test test_failure_log_missing_file_is_fine
finish
