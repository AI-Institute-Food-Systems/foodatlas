#!/usr/bin/env bash
# Real backend/ie code on temp data: the runner's empty-input path and
# parse_predictions, run by the main tree's IE venv python against this
# worktree's backend/ie/src (symlinked into a temp IE_DIR). SLURM and the GPUs
# stay stubbed; the vLLM runner is still the fake.
source "$(dirname "${BASH_SOURCE[0]}")/gemma_test_helpers.sh"

capture() { OUT="$("$@")" && RC=0 || RC=$?; }

# check_json FILE PYTHON_ASSERTIONS — `data` is the parsed file.
check_json() {
    printf 'import json, sys\ndata = json.load(open(sys.argv[1]))\n%s\n' "$2" >"$CASE/check.py"
    "$REAL_IE_PYTHON" -I "$CASE/check.py" "$1" || fail "JSON check failed for $1"
}

# The job runs as sbatch would start it: no driver variables in its env.
make_and_run_job() {
    make_job
    export CUDA_VISIBLE_DEVICES=0,1,2,3
    script_stub nvidia-smi "0;0;0;0"
    run_job clean
}

test_real_ie_python_sees_worktree_src_and_poison_works() {
    use_real_ie_code || return 0
    local src_file
    src_file="$(cd "$IE_DIR" && env -u PYTHONPATH "$REAL_IE_PYTHON" -c 'import src; print(src.__file__)')"
    assert_eq "$src_file" "$IE_DIR/src/__init__.py" "src package used by -m from IE_DIR"
    # Control for the tests below: a leaked job PYTHONPATH breaks pandas.
    if PYTHONPATH="$FAKE_SITE" "$REAL_IE_PYTHON" -c 'import pandas' 2>/dev/null; then
        fail "poison site did not break pandas — PYTHONPATH tests would prove nothing"
    fi
}

test_real_empty_marker_end_to_end() {
    use_real_ie_code || return 0
    write_input "$RUN_DATE" ""
    export PYTHONPATH="$FAKE_SITE"
    capture gemma_write_empty_marker "$RUN_DATE"
    assert_eq "$RC" 0 "exit"
    assert_eq "$OUT" "" "stdout"
    assert_eq "$(head -n 1 "$OUT_DIR/extraction_predicted.tsv")" \
        $'pmcid\tsection\tmatched_query\tsentence\tprob\tresponse' "empty TSV header"
    assert_eq "$(wc -l <"$OUT_DIR/extraction_predicted.tsv")" 1 "empty TSV rows"
    assert_eq "$(cat "$OUT_DIR/run_info.json")" \
        $'{\n  "model": "gemma-4-31B-it",\n  "date": "2026_12_18"\n}' "run_info.json"
    check_json "$OUT_DIR/extraction_predicted.json" 'assert data == {}, data'
    assert_no_calls sbatch nvidia-smi uv squeue gemma-python aws
    assert_no_convert_dirs
    assert_contains "$LOG_DIR/ie.log" "No sentences to extract"
}

expect_count() {
    capture gemma_input_sentences "$RUN_DATE"
    assert_eq "$RC" 0 "exit for $1"
    assert_eq "$OUT" "$2" "rows in $1"
}

# Expected values are what the runner's pandas read gives (checked by hand).
test_real_input_count_matches_the_runner_read() {
    use_real_ie_code || return 0
    write_input "$RUN_DATE"
    expect_count "a header-only file" 0
    write_input "$RUN_DATE" "" "   " $'\r' ""
    expect_count "blank, space-only and CR lines" 0
    write_input "$RUN_DATE" $'\t\t\t\t'
    expect_count "a tab-only row" 1
    write_input "$RUN_DATE" $'PMC1\tINTRO\tapple\t"Apples,\nover two lines"\t0.9'
    expect_count "a quoted field spanning two lines" 1
    write_input "$RUN_DATE" $'PMC1\tA\tx\tOne.\t0.9' $'PMC2\tA\ty\tTwo.\t0.8' $'PMC3\tA\tz\tThree.\t0.7'
    expect_count "three rows" 3
}

# -I keeps the current directory off sys.path: a pandas/ there can't shadow it.
test_real_input_count_ignores_the_current_directory() {
    use_real_ie_code || return 0
    write_input "$RUN_DATE" $'PMC1\tA\tx\tOne.\t0.9'
    mkdir -p "$CASE/shadow/pandas"
    echo 'raise ImportError("pandas shadowed from the current directory")' >"$CASE/shadow/pandas/__init__.py"
    cd "$CASE/shadow"
    expect_count "a file counted from a directory holding pandas/" 1
}

# The real runner itself must see these weeks the way the count does.
test_real_runner_agrees_on_empty_weeks() {
    use_real_ie_code || return 0
    write_input "$RUN_DATE" "" "   " $'\r'
    capture gemma_write_empty_marker "$RUN_DATE"
    assert_eq "$RC" 0 "empty marker for blank-only lines"
    assert_file "$OUT_DIR/extraction_predicted.json"
    rm -r "$OUT_DIR"
    write_input "$RUN_DATE" $'\t\t\t\t'
    capture gemma_write_empty_marker "$RUN_DATE"
    assert_eq "$RC" 1 "a tab-only row is a sentence to the runner, not an empty week"
    assert_absent "$OUT_DIR"
    # The real runner skips its empty path too: it goes for vLLM (absent here).
    local input="$IE_DIR/outputs/filtering/$RUN_DATE/filtered_sentences/information_extraction_input.tsv"
    if (cd "$IE_DIR" && env -u PYTHONPATH "$REAL_IE_PYTHON" -m src.pipeline.extraction.gemma.runner \
        --input_path "$input" --output_dir "$CASE/probe") >"$CASE/probe.log" 2>&1; then
        fail "the runner took its empty path on a tab-only row"
    fi
    assert_contains "$CASE/probe.log" "vllm"
    assert_absent "$CASE/probe/extraction_predicted.tsv"
}

test_real_job_converts_the_runner_tsv() {
    use_real_ie_code || return 0
    make_and_run_job
    assert_eq "$JOB_RC" 0 "job exit"
    assert_file "$OUT_DIR/run_info.json"
    check_json "$OUT_DIR/extraction_predicted.json" '
assert list(data) == ["0", "1"], list(data)
first, second = data["0"], data["1"]
assert first["pmcid"] == 123 and first["matched_query"] == "apple", first
assert first["prob"] == 0.98, first["prob"]
assert first["triplets"] == [["apple", "quercetin", "5 mg/g", ""]], first["triplets"]
assert second["pmcid"] == 456 and second["triplets"] == [], second'
    assert_no_convert_dirs
}

test_real_job_parse_failure_leaves_no_json() {
    use_real_ie_code || return 0
    printf 'pmcid\tsentence\nPMC1\tno response column\n' >"$FAKE_RUNNER_TSV"
    make_and_run_job
    [[ "$JOB_RC" -ne 0 ]] || fail "a TSV parse_predictions rejects must fail the job"
    assert_contains "$CASE/job.err" "KeyError"
    assert_file "$OUT_DIR/run_info.json"
    assert_absent "$OUT_DIR/extraction_predicted.json"
    assert_no_convert_dirs
}

run_test test_real_ie_python_sees_worktree_src_and_poison_works
run_test test_real_empty_marker_end_to_end
run_test test_real_input_count_matches_the_runner_read
run_test test_real_input_count_ignores_the_current_directory
run_test test_real_runner_agrees_on_empty_weeks
run_test test_real_job_converts_the_runner_tsv
run_test test_real_job_parse_failure_leaves_no_json
finish
