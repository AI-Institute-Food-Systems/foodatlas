#!/usr/bin/env bash
# The generated gemma.sbatch under production-like conditions: a runner that
# crashes mid-way, an empty environment, a hung nvidia-smi, setting overrides.
source "$(dirname "${BASH_SOURCE[0]}")/gemma_test_helpers.sh"

test_job_runner_crash_after_partial_tsv_leaves_no_json() {
    export FAKE_RUNNER=partial-then-fail
    make_job
    export CUDA_VISIBLE_DEVICES=0,1,2,3
    script_stub nvidia-smi "0;0;0;0"
    run_job
    [[ "$JOB_RC" -ne 0 ]] || fail "a runner crash must fail the job even with a partial .tsv on disk"
    assert_file "$OUT_DIR/extraction_predicted.tsv"
    assert_absent "$OUT_DIR/extraction_predicted.json"
    assert_absent "$OUT_DIR/run_info.json"
    assert_no_calls ie-python
}

# sbatch starts the job without the driver's shell variables (IE_DIR, LOG_DIR,
# GEMMA_*, GPU_*, IE_PYTHON): every value must be baked into the file.
test_job_is_self_contained() {
    make_job
    export CUDA_VISIBLE_DEVICES=0,1,2,3
    script_stub nvidia-smi "0;0;0;0"
    run_job clean
    assert_eq "$JOB_RC" 0 "job exit under env -i"
    assert_contains "$CALLS" "gemma-python cwd=$IE_DIR cuda=0,1,2,3 pythonpath=$FAKE_SITE"
    assert_contains "$STUB_STATE/runner.args" "$GEMMA_MODEL_DIR"
    assert_contains "$CALLS" "ie-python src.pipeline.extraction.parse_predictions cwd=$IE_DIR pythonpath=<unset>"
    assert_file "$OUT_DIR/extraction_predicted.json"
    assert_eq "$(cat "$OUT_DIR/run_info.json")" \
        $'{\n  "model": "gemma-4-31B-it",\n  "date": "2026_12_18"\n}' "run_info.json"
}

test_job_honours_gpu_free_mib_override() {
    export GPU_FREE_MIB=500
    make_job
    export CUDA_VISIBLE_DEVICES=0,1,2,3
    # 600 and 500 would be free at the 2000 default; 499 is free at 500.
    script_stub nvidia-smi "10;600;10;10" "10;10;500;10" "499;0;0;0"
    run_job clean
    assert_eq "$JOB_RC" 0 "job exit"
    assert_calls nvidia-smi 3
}

test_job_writes_an_overridden_model_name() {
    export GEMMA_MODEL_NAME=gemma-test-7b
    make_job
    export CUDA_VISIBLE_DEVICES=0,1,2,3
    script_stub nvidia-smi "0;0;0;0"
    run_job clean
    assert_eq "$JOB_RC" 0 "job exit"
    assert_eq "$(cat "$OUT_DIR/run_info.json")" \
        $'{\n  "model": "gemma-test-7b",\n  "date": "2026_12_18"\n}' "run_info.json"
}

test_job_hung_nvidia_smi_counts_as_busy() {
    make_job
    export CUDA_VISIBLE_DEVICES=0,1,2,3
    script_stub nvidia-smi HANG "0;0;0;0"
    run_job clean
    assert_eq "$JOB_RC" 0 "job exit"
    grep -qxF "timeout 60 nvidia-smi --query-gpu=memory.used --format=csv,noheader,nounits --id=0,1,2,3" "$CALLS" \
        || fail "nvidia-smi is not run under 'timeout 60'"
    assert_calls nvidia-smi 2
    assert_contains "$CASE/job.err" "nvidia-smi failed or timed out"
}

run_test test_job_runner_crash_after_partial_tsv_leaves_no_json
run_test test_job_is_self_contained
run_test test_job_honours_gpu_free_mib_override
run_test test_job_writes_an_overridden_model_name
run_test test_job_hung_nvidia_smi_counts_as_busy
finish
