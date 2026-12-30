#!/usr/bin/env bash
# gemma_submit: the batch file it writes and how it calls sbatch (all stubbed).
source "$(dirname "${BASH_SOURCE[0]}")/gemma_test_helpers.sh"

submit() {
    SUBMIT_OUT="$(gemma_submit "$RUN_DATE")" && SUBMIT_RC=0 || SUBMIT_RC=$?
}

test_settings_have_the_documented_defaults() {
    unset GEMMA_ENV GEMMA_MODEL_DIR GEMMA_MODEL_NAME GEMMA_PARTITION GEMMA_GPUS GPU_FREE_MIB \
        GPU_WAIT_INTERVAL GEMMA_GPU_WAIT_MAX GEMMA_POLL_INTERVAL GEMMA_WAIT_MAX GEMMA_CANCEL_WAIT IE_PYTHON
    source "$GEMMA_LIB"  # no function runs below: GEMMA_ENV is the real env now
    assert_eq "$GEMMA_ENV" /mnt/share/kaichixie/miniconda3/envs/gemma4_infer GEMMA_ENV
    assert_eq "$GEMMA_MODEL_DIR" /mnt/share/kaichixie/model_weights/gemma-4-31B-it GEMMA_MODEL_DIR
    assert_eq "$GEMMA_MODEL_NAME" gemma-4-31B-it GEMMA_MODEL_NAME
    assert_eq "$GEMMA_PARTITION" aifshpc1 GEMMA_PARTITION
    assert_eq "$GEMMA_GPUS" 4 GEMMA_GPUS
    assert_eq "$GPU_FREE_MIB" 2000 GPU_FREE_MIB
    assert_eq "$GPU_WAIT_INTERVAL" 120 GPU_WAIT_INTERVAL
    assert_eq "$GEMMA_GPU_WAIT_MAX" 21600 GEMMA_GPU_WAIT_MAX
    assert_eq "$GEMMA_POLL_INTERVAL" 300 GEMMA_POLL_INTERVAL
    assert_eq "$GEMMA_WAIT_MAX" 72000 GEMMA_WAIT_MAX
    assert_eq "$GEMMA_CANCEL_WAIT" 300 GEMMA_CANCEL_WAIT
    assert_eq "$(_gemma_ie_python)" "$IE_DIR/.venv/bin/python" "IE_PYTHON default"
}

test_submit_writes_every_directive() {
    unset GEMMA_GPU_WAIT_MAX GPU_WAIT_INTERVAL
    source "$GEMMA_LIB"  # library defaults, as in production
    write_input "$RUN_DATE" $'PMC1\tINTRO\tapple\tApples.\t0.9'
    submit
    assert_eq "$SUBMIT_RC" 0 "exit"
    local sb="$LOG_DIR/gemma.sbatch" directive
    assert_file "$sb"
    for directive in \
        "--job-name=$JOB_NAME" --partition=aifshpc1 --nodes=1 --gres=gpu:4 \
        --cpus-per-task=16 --mem=180G --time=1080 \
        "--output=$LOG_DIR/gemma_%j.out" "--error=$LOG_DIR/gemma_%j.err"; do
        grep -qxF -- "#SBATCH $directive" "$sb" || fail "missing '#SBATCH $directive'"
    done
    assert_eq "$(head -n 1 "$sb")" '#!/usr/bin/env bash' "shebang"
    grep -qx 'wait_interval=120' "$sb" || fail "GPU_WAIT_INTERVAL default not baked in"
    grep -qx 'free_mib=2000' "$sb" || fail "GPU_FREE_MIB default not baked in"
    grep -qx 'wait_max=21600' "$sb" || fail "GEMMA_GPU_WAIT_MAX default not baked in"
    assert_contains "$sb" "--gpu_memory_utilization 0.85"
    assert_contains "$sb" "Oct 16 and Oct 23 2026"
}

test_submit_time_covers_gpu_wait_plus_12h() {
    write_input "$RUN_DATE" $'PMC1\tINTRO\tapple\tApples.\t0.9'
    export GEMMA_GPU_WAIT_MAX=3601
    submit
    # ceil((3601 + 43200) / 60) minutes
    grep -qxF -- "#SBATCH --time=781" "$LOG_DIR/gemma.sbatch" || fail "--time does not cover the GPU wait + 12 h"
}

test_submit_honours_overrides() {
    write_input "$RUN_DATE" $'PMC1\tINTRO\tapple\tApples.\t0.9'
    export GEMMA_GPUS=2 GEMMA_PARTITION=testpart
    submit
    assert_eq "$SUBMIT_RC" 0 "exit"
    grep -qxF -- "#SBATCH --gres=gpu:2" "$LOG_DIR/gemma.sbatch" || fail "GEMMA_GPUS ignored"
    grep -qxF -- "#SBATCH --partition=testpart" "$LOG_DIR/gemma.sbatch" || fail "GEMMA_PARTITION ignored"
    assert_contains "$LOG_DIR/gemma.sbatch" "gpus=2"
}

test_submit_prints_only_the_job_id_and_does_not_wait() {
    write_input "$RUN_DATE" $'PMC1\tINTRO\tapple\tApples.\t0.9'
    submit
    assert_eq "$SUBMIT_RC" 0 "exit"
    assert_eq "$SUBMIT_OUT" 4242 "stdout"
    assert_contains "$LOG_DIR/pipeline.log" "Submitted Gemma job 4242"
    assert_calls sbatch 1
    assert_contains "$CALLS" "sbatch --parsable $LOG_DIR/gemma.sbatch"
    assert_lacks "$CALLS" "--wait"
    assert_no_calls nvidia-smi squeue scancel uv aws srun salloc scontrol
}

test_submit_strips_cluster_suffix() {
    write_input "$RUN_DATE" $'PMC1\tINTRO\tapple\tApples.\t0.9'
    echo "4243;taglab" >"$STUB_STATE/sbatch.out"
    submit
    assert_eq "$SUBMIT_RC" 0 "exit"
    assert_eq "$SUBMIT_OUT" 4243 "stdout"
}

test_submit_sbatch_failure_prints_nothing() {
    write_input "$RUN_DATE" $'PMC1\tINTRO\tapple\tApples.\t0.9'
    echo 1 >"$STUB_STATE/sbatch.rc"
    submit
    [[ "$SUBMIT_RC" -ne 0 ]] || fail "sbatch failure must give a non-zero exit"
    assert_eq "$SUBMIT_OUT" "" "stdout"
}

test_submit_rejects_output_that_is_not_a_job_id() {
    write_input "$RUN_DATE" $'PMC1\tINTRO\tapple\tApples.\t0.9'
    local bad
    for bad in "Submitted batch job 12" "" "12 " "x12" $'12\nRUN_DATE=evil'; do
        printf '%s\n' "$bad" >"$STUB_STATE/sbatch.out"
        submit
        [[ "$SUBMIT_RC" -ne 0 ]] || fail "accepted sbatch output '$bad'"
        assert_eq "$SUBMIT_OUT" "" "stdout for sbatch output '$bad'"
    done
}

test_submit_unwritable_log_dir_skips_sbatch() {
    write_input "$RUN_DATE" $'PMC1\tINTRO\tapple\tApples.\t0.9'
    : >"$LOG_DIR/pipeline.log"  # log() can still append; gemma.sbatch can't be created
    chmod a-w "$LOG_DIR"
    submit
    chmod u+w "$LOG_DIR"
    [[ "$SUBMIT_RC" -ne 0 ]] || fail "unwritable gemma.sbatch must give a non-zero exit"
    assert_eq "$SUBMIT_OUT" "" "stdout"
    assert_no_calls sbatch
}

test_submit_sbatch_path_not_a_file_skips_sbatch() {
    write_input "$RUN_DATE" $'PMC1\tINTRO\tapple\tApples.\t0.9'
    mkdir "$LOG_DIR/gemma.sbatch"  # a directory: the redirect fails even as root
    submit
    [[ "$SUBMIT_RC" -ne 0 ]] || fail "unwritable gemma.sbatch must give a non-zero exit"
    assert_eq "$SUBMIT_OUT" "" "stdout"
    assert_no_calls sbatch
}

test_submit_site_probe_failure_skips_sbatch() {
    write_input "$RUN_DATE" $'PMC1\tINTRO\tapple\tApples.\t0.9'
    export FAKE_SITE_PROBE=fail
    submit
    [[ "$SUBMIT_RC" -ne 0 ]] || fail "site-packages probe failure must give a non-zero exit"
    assert_eq "$SUBMIT_OUT" "" "stdout"
    assert_no_calls sbatch
    assert_absent "$LOG_DIR/gemma.sbatch"
}

# Bash arithmetic reads 08 as bad octal and 010 as 8.
test_submit_rejects_leading_zeros_and_zero_gpus() {
    write_input "$RUN_DATE" $'PMC1\tINTRO\tapple\tApples.\t0.9'
    local setting
    for setting in GEMMA_GPU_WAIT_MAX=08 GEMMA_GPU_WAIT_MAX=010 GPU_WAIT_INTERVAL=09 \
        GPU_FREE_MIB=0500 GEMMA_GPUS=04 GEMMA_GPUS=0; do
        (
            export "$setting"
            submit
            [[ "$SUBMIT_RC" -ne 0 ]] || fail "accepted $setting"
            assert_eq "$SUBMIT_OUT" "" "stdout with $setting"
        )
    done
    assert_no_calls sbatch
}

test_submit_refuses_missing_inputs() {
    submit  # no filtering output yet
    [[ "$SUBMIT_RC" -ne 0 ]] || fail "missing input must give a non-zero exit"
    write_input "$RUN_DATE" $'PMC1\tINTRO\tapple\tApples.\t0.9'
    rm -r "$GEMMA_MODEL_DIR"
    submit
    [[ "$SUBMIT_RC" -ne 0 ]] || fail "missing weights must give a non-zero exit"
    assert_eq "$SUBMIT_OUT" "" "stdout"
    assert_no_calls sbatch
}

test_submit_rejects_bad_run_date_and_settings() {
    write_input "$RUN_DATE" $'PMC1\tINTRO\tapple\tApples.\t0.9'
    SUBMIT_OUT="$(gemma_submit "2026-12-18")" && SUBMIT_RC=0 || SUBMIT_RC=$?
    [[ "$SUBMIT_RC" -ne 0 ]] || fail "accepted RUN_DATE 2026-12-18"
    export GEMMA_GPU_WAIT_MAX=6h
    submit
    [[ "$SUBMIT_RC" -ne 0 ]] || fail "accepted GEMMA_GPU_WAIT_MAX=6h"
    assert_eq "$SUBMIT_OUT" "" "stdout"
    assert_no_calls sbatch
}

run_test test_settings_have_the_documented_defaults
run_test test_submit_writes_every_directive
run_test test_submit_rejects_leading_zeros_and_zero_gpus
run_test test_submit_time_covers_gpu_wait_plus_12h
run_test test_submit_honours_overrides
run_test test_submit_prints_only_the_job_id_and_does_not_wait
run_test test_submit_strips_cluster_suffix
run_test test_submit_sbatch_failure_prints_nothing
run_test test_submit_rejects_output_that_is_not_a_job_id
run_test test_submit_unwritable_log_dir_skips_sbatch
run_test test_submit_sbatch_path_not_a_file_skips_sbatch
run_test test_submit_site_probe_failure_skips_sbatch
run_test test_submit_refuses_missing_inputs
run_test test_submit_rejects_bad_run_date_and_settings
finish
