#!/usr/bin/env bash
# The generated gemma.sbatch, run directly with bash: fake Gemma/IE pythons and
# a scripted nvidia-smi stand in for vLLM, pandas and the GPUs.
source "$(dirname "${BASH_SOURCE[0]}")/gemma_test_helpers.sh"

first_line_of() { grep -n -m1 -- "$1" "$CALLS" | cut -d: -f1; }
last_line_of() { grep -n -- "$1" "$CALLS" | tail -n 1 | cut -d: -f1; }

test_job_runs_runner_from_ie_dir_with_expected_args() {
    make_job
    export CUDA_VISIBLE_DEVICES=0,1,2,3
    script_stub nvidia-smi "10;20;30;40"
    run_job
    assert_eq "$JOB_RC" 0 "job exit"
    local input="$IE_DIR/outputs/filtering/$RUN_DATE/filtered_sentences/information_extraction_input.tsv"
    assert_eq "$(tr '\n' ' ' <"$STUB_STATE/runner.args")" \
        "-m src.pipeline.extraction.gemma.runner --input_path $input --output_dir $OUT_DIR --model_dir $GEMMA_MODEL_DIR --tensor_parallel_size 4 --gpu_memory_utilization 0.85 " \
        "runner arguments"
    assert_contains "$CALLS" "gemma-python cwd=$IE_DIR cuda=0,1,2,3 pythonpath=$FAKE_SITE"
    assert_contains "$CALLS" "nvidia-smi --query-gpu=memory.used --format=csv,noheader,nounits --id=0,1,2,3"
}

test_job_writes_run_info_then_json_last() {
    make_job
    export CUDA_VISIBLE_DEVICES=0,1,2,3
    script_stub nvidia-smi "0;0;0;0"
    run_job
    assert_eq "$JOB_RC" 0 "job exit"
    assert_eq "$(cat "$OUT_DIR/run_info.json")" \
        $'{\n  "model": "gemma-4-31B-it",\n  "date": "2026_12_18"\n}' "run_info.json"
    assert_contains "$CALLS" "parse-saw run_info=yes json=no"
    assert_eq "$(cat "$OUT_DIR/extraction_predicted.json")" '{"0": {"pmcid": 1}}' "extraction_predicted.json"
    # Same inode as the file parse wrote: renamed into place, never copied.
    assert_contains "$CALLS" "parse-wrote-inode=$(stat -c %i "$OUT_DIR/extraction_predicted.json")"
    (( $(first_line_of gemma-python) < $(first_line_of "ie-python src.pipeline.extraction.parse_predictions") )) \
        || fail "parse ran before the runner"
    assert_no_convert_dirs
}

test_job_ie_python_runs_without_pythonpath() {
    export PYTHONPATH=/inherited/from/submitter
    make_job
    export CUDA_VISIBLE_DEVICES=0,1,2,3
    script_stub nvidia-smi "0;0;0;0"
    run_job
    assert_eq "$JOB_RC" 0 "job exit"
    assert_contains "$CALLS" "gemma-python cwd=$IE_DIR cuda=0,1,2,3 pythonpath=$FAKE_SITE:/inherited/from/submitter"
    assert_contains "$CALLS" "ie-python src.pipeline.extraction.parse_predictions cwd=$IE_DIR pythonpath=<unset>"
}

test_job_waits_while_gpus_busy_then_runs() {
    make_job
    export CUDA_VISIBLE_DEVICES=0,1,2,3
    # 2000 MiB is not below GPU_FREE_MIB=2000; 1999 is.
    script_stub nvidia-smi "30000;10;10;10" "30000;10;10;10" "10;10;2000;10" "10;10;1999;10"
    run_job
    assert_eq "$JOB_RC" 0 "job exit"
    assert_calls nvidia-smi 4
    assert_eq "$(grep '^nvidia-smi ' "$CALLS" | sort -u | wc -l)" 1 "distinct nvidia-smi invocations"
    assert_calls gemma-python 1
    (( $(last_line_of '^nvidia-smi') < $(first_line_of gemma-python) )) || fail "runner started before the GPUs were free"
    assert_file "$OUT_DIR/extraction_predicted.json"
}

test_job_exits_75_when_gpus_stay_busy() {
    export GEMMA_GPU_WAIT_MAX=0
    make_job
    export CUDA_VISIBLE_DEVICES=0,1,2,3
    script_stub nvidia-smi "30000;30000;30000;30000"
    run_job
    assert_eq "$JOB_RC" 75 "job exit"
    assert_no_calls gemma-python ie-python
    assert_absent "$OUT_DIR/extraction_predicted.json"
    assert_absent "$OUT_DIR/run_info.json"
    assert_contains "$CASE/job.err" "exiting 75 without loading the model"
}

# $SECONDS ticks on whole wall-clock seconds, so the check count varies; these
# bounds hold regardless: two 1 s sleeps put the third check >= 2 s after the
# start, and giving up needs either a sleep or a first check that took > 1 s.
test_job_gpu_wait_gives_up_after_wait_max_seconds() {
    export GEMMA_GPU_WAIT_MAX=2 GPU_WAIT_INTERVAL=1
    make_job
    export CUDA_VISIBLE_DEVICES=0,1,2,3
    script_stub nvidia-smi "30000;0;0;0"
    local started_ms elapsed_ms checks
    started_ms=$(( $(date +%s%N) / 1000000 ))
    run_job
    elapsed_ms=$(( $(date +%s%N) / 1000000 - started_ms ))
    assert_eq "$JOB_RC" 75 "job exit"
    checks="$(call_count nvidia-smi)"
    (( checks >= 1 && checks <= 3 )) || fail "expected at most 3 GPU checks, got $checks"
    (( elapsed_ms >= 1000 )) || fail "gave up after ${elapsed_ms} ms, before waiting 1 s"
    assert_no_calls gemma-python
}

test_job_nvidia_smi_failure_counts_as_busy() {
    make_job
    export CUDA_VISIBLE_DEVICES=0,1,2,3
    script_stub nvidia-smi FAIL FAIL "0;0;0;0"
    run_job
    assert_eq "$JOB_RC" 0 "job exit"
    assert_calls nvidia-smi 3
    assert_contains "$CASE/job.err" "nvidia-smi failed"
}

test_job_nvidia_smi_failing_until_wait_max_exits_75() {
    export GEMMA_GPU_WAIT_MAX=0
    make_job
    export CUDA_VISIBLE_DEVICES=0,1,2,3
    script_stub nvidia-smi FAIL
    run_job
    assert_eq "$JOB_RC" 75 "job exit"
    assert_no_calls gemma-python
}

test_job_missing_or_bad_readings_count_as_busy() {
    make_job
    export CUDA_VISIBLE_DEVICES=0,1,2,3
    script_stub nvidia-smi "0;0;0" "0;0;0;[N/A]" "" "0;0;0;0;0" "0 MiB;0;0;0" "0;0;0;0"
    run_job
    assert_eq "$JOB_RC" 0 "job exit"
    assert_calls nvidia-smi 6
    assert_calls gemma-python 1
}

test_job_rejects_bad_cuda_visible_devices() {
    make_job
    local value
    for value in -1 "" 0,1 0,1,2,3,4 a,b,c,d 0,1,2,3, "0 1 2 3" GPU-1a2b,1,2,3; do
        export CUDA_VISIBLE_DEVICES="$value"
        run_job
        assert_eq "$JOB_RC" 1 "exit for CUDA_VISIBLE_DEVICES='$value'"
    done
    unset CUDA_VISIBLE_DEVICES
    run_job
    assert_eq "$JOB_RC" 1 "exit with CUDA_VISIBLE_DEVICES unset"
    assert_contains "$CASE/job.err" "is not a list of 4 GPU indices"
    assert_no_calls nvidia-smi gemma-python ie-python
    assert_absent "$OUT_DIR"
}

test_job_keeps_a_correct_cuda_visible_devices() {
    export GEMMA_GPUS=2
    make_job
    export CUDA_VISIBLE_DEVICES=3,1
    script_stub nvidia-smi "5;6"
    run_job
    assert_eq "$JOB_RC" 0 "job exit"
    assert_contains "$CALLS" "--id=3,1"
    assert_contains "$CALLS" "gemma-python cwd=$IE_DIR cuda=3,1 "
    assert_contains "$STUB_STATE/runner.args" "--tensor_parallel_size"
    assert_eq "$(grep -A1 -- --tensor_parallel_size "$STUB_STATE/runner.args" | tail -n 1)" 2 "tensor parallel size"
}

test_job_runner_failure_leaves_no_json() {
    export FAKE_RUNNER=fail
    make_job
    export CUDA_VISIBLE_DEVICES=0,1,2,3
    script_stub nvidia-smi "0;0;0;0"
    run_job
    [[ "$JOB_RC" -ne 0 ]] || fail "runner failure must fail the job"
    assert_no_calls ie-python
    assert_absent "$OUT_DIR/extraction_predicted.json"
}

test_job_runner_without_output_leaves_no_json() {
    export FAKE_RUNNER=no-output
    make_job
    export CUDA_VISIBLE_DEVICES=0,1,2,3
    script_stub nvidia-smi "0;0;0;0"
    run_job
    [[ "$JOB_RC" -ne 0 ]] || fail "a runner that wrote nothing must fail the job"
    assert_contains "$CASE/job.err" "the runner produced no"
    assert_absent "$OUT_DIR/extraction_predicted.json"
}

test_job_parse_failure_leaves_no_partial_json() {
    export FAKE_PARSE=fail
    make_job
    export CUDA_VISIBLE_DEVICES=0,1,2,3
    script_stub nvidia-smi "0;0;0;0"
    run_job
    [[ "$JOB_RC" -ne 0 ]] || fail "parse failure must fail the job"
    assert_contains "$CALLS" "parse-saw"
    assert_absent "$OUT_DIR/extraction_predicted.json"
    assert_no_convert_dirs
}

run_test test_job_runs_runner_from_ie_dir_with_expected_args
run_test test_job_writes_run_info_then_json_last
run_test test_job_ie_python_runs_without_pythonpath
run_test test_job_waits_while_gpus_busy_then_runs
run_test test_job_exits_75_when_gpus_stay_busy
run_test test_job_gpu_wait_gives_up_after_wait_max_seconds
run_test test_job_nvidia_smi_failure_counts_as_busy
run_test test_job_nvidia_smi_failing_until_wait_max_exits_75
run_test test_job_missing_or_bad_readings_count_as_busy
run_test test_job_rejects_bad_cuda_visible_devices
run_test test_job_keeps_a_correct_cuda_visible_devices
run_test test_job_runner_failure_leaves_no_json
run_test test_job_runner_without_output_leaves_no_json
run_test test_job_parse_failure_leaves_no_partial_json
finish
