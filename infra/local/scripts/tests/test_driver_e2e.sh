#!/usr/bin/env bash
# Driver test, end to end with the real lib/weekly_gemma.sh of the tree under
# test: no state file -> PUBLISHED, with SLURM and the GPUs stubbed (stub
# sbatch runs the generated batch script on the spot). Skips (and passes) when
# the library is not in the tree (acceptance 17).
source "$(dirname "${BASH_SOURCE[0]}")/harness.sh"

REAL_GEMMA_LIB="$SCRIPTS_SRC/lib/weekly_gemma.sh"

use_real_gemma_library() {
    local cmd
    cp "$REAL_GEMMA_LIB" "$SCRIPTS/lib/weekly_gemma.sh"
    for cmd in sbatch squeue nvidia-smi; do
        cp "$HARNESS_DIR/stubs/e2e/$cmd" "$T/bin/$cmd"
    done
    cp "$HARNESS_DIR/stubs/e2e/gemma_python" "$T/gemma_env/bin/python"
    cp "$HARNESS_DIR/stubs/e2e/ie_python" "$T/ie_python"
    chmod +x "$T/bin"/* "$T/gemma_env/bin/python" "$T/ie_python"
    guard_path
    export IE_PYTHON="$T/ie_python" GEMMA_POLL_INTERVAL=1 GEMMA_WAIT_MAX=60 \
        GPU_WAIT_INTERVAL=1 GEMMA_GPU_WAIT_MAX=5 GEMMA_CANCEL_WAIT=5 USER="${USER:-weekly-test}"
}

test_real_gemma_library_takes_a_week_to_published() {
    if [[ ! -f "$REAL_GEMMA_LIB" ]]; then
        echo "SKIP: $REAL_GEMMA_LIB is not in this tree"
        return 0
    fi
    use_real_gemma_library
    local week_logs="$SCRIPTS/logs/weekly/2026_12_18" extraction="$IE/outputs/extraction/2026_12_18"
    run_driver --build-and-publish --no-prompt
    if [[ "$RC" -ne 0 && -f "$week_logs/gemma_7001.err" ]]; then
        sed 's/^/    batch err | /' "$week_logs/gemma_7001.err" | tail -n 20 >&2
    fi
    assert_rc 0
    assert_state STATE PUBLISHED
    assert_state GEMMA_JOB 7001
    assert_state FAILURES 0
    assert_calls "sbatch " 1
    assert_called "batch job 7001 exited 0"
    assert_called "gemma-python -m src.pipeline.extraction.gemma.runner"
    assert_called "ie-python -m src.pipeline.extraction.parse_predictions"
    assert_not_called "FORBIDDEN"
    assert_file "$week_logs/gemma.sbatch"
    grep -qF -- "--job-name=gemma4-ie-2026_12_18" "$week_logs/gemma.sbatch" || fail "batch job name"
    assert_file "$extraction/extraction_predicted.json"
    assert_file "$extraction/run_info.json"
    assert_called "publish-bundle.sh v4.18 release_notes/SUMMARY-v4.18.md"
}

run_test test_real_gemma_library_takes_a_week_to_published
finish_tests
