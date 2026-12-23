#!/usr/bin/env bash
# Driver tests: a whole week from no state file, finished weeks left alone,
# resuming from every non-terminal state (acceptance 1-3).
source "$(dirname "${BASH_SOURCE[0]}")/harness.sh"

# One signature per step, in order: the call only that step makes.
STEP_STATES=(STARTED IE_DONE GEMMA_QUEUED GEMMA_DONE KGC_DONE NOTES_DONE S3_SYNCED RDS_LOADED)
STEP_CALLS=("@backend/ie" "gemma_submit" "gemma_wait" "uv run python main.py run @backend/kgc"
            "render_newsletter.py" "sync-outputs-to-s3.sh" "run-data-load.sh" "publish-bundle.sh")

test_no_state_file_runs_every_step_to_published() {
    run_driver --build-and-publish --no-prompt
    assert_rc 0
    assert_no_log "Run failed"
    local version
    version="$(cat "$T/s3/outputs/LATEST")"
    assert_eq "$(cat "$WEEKLY_STATE_FILE")" "$(printf '%s\n' RUN_DATE=2026_12_18 VERSION=v4.18 \
        STATE=PUBLISHED GEMMA_JOB=5000 "S3_VERSION=$version" FAILURES=0)" "final state file"
    local expected=(
        "uv run python main.py run --stages 1:3 @backend/ie"
        "gemma_find_job 2026_12_18"
        "gemma_input_sentences 2026_12_18"
        "gemma_submit 2026_12_18"
        "gemma_job_active 5000"
        "gemma_wait 5000"
        "uv run python main.py run @backend/kgc"
        "uv run python scripts/render_newsletter.py @backend/kgc"
        "uv run python scripts/render_summary.py --version v4.18 @backend/kgc"
        "uv run python main.py report --fail-if-unchanged @backend/kgc"
        "sync-outputs-to-s3.sh "
        "run-data-load.sh $version"
        "publish-bundle.sh v4.18 release_notes/SUMMARY-v4.18.md --kgc-run $version --release-date 2026-12-18 @backend/kgc"
    )
    assert_eq "$(grep -v '^aws ' "$CALLS")" "$(printf '%s\n' "${expected[@]}")" "calls in order"
    assert_called "aws sts get-caller-identity"
    assert_file "$IE/outputs/extraction/2026_12_18/extraction_predicted.json"
    assert_file "$SCRIPTS/logs/weekly/2026_12_18/pipeline.log"
    assert_no_alert
    assert_eq "$(cat "$T/stdout" | grep -c 'State:' || true)" 0 "log lines on stdout"
}

test_no_flag_run_opens_the_week_and_skip_ingest_limits_kgc() {
    run_driver --no-prompt --skip-ingest
    assert_rc 0
    assert_state STATE NOTES_DONE
    assert_called "uv run python main.py run --stages 1:7 @backend/kgc"
    assert_not_called "main.py report"
    assert_not_called "aws sts"
}

test_finished_week_is_left_alone() {
    local state="$1"
    seed_outputs NOTES_DONE
    write_state "STATE=$state" "S3_VERSION=20261218T150000Z"
    snapshot_state
    WEEKLY_TODAY=2026_12_24 run_driver --build-and-publish --no-prompt
    assert_rc 0
    assert_no_calls
    assert_state_unchanged
    assert_log "nothing to do"
}

test_resume_runs_only_the_remaining_steps() {
    local state="$1" i from
    for i in "${!STEP_STATES[@]}"; do [[ "${STEP_STATES[$i]}" == "$state" ]] && from="$i"; done
    seed_outputs "$state"
    local extra=()
    if [[ "$state" == GEMMA_QUEUED ]]; then
        echo "4242 2026_12_18" > "$T/gemma/jobs"
        rm "$IE/outputs/extraction/2026_12_18/extraction_predicted.json" 2>/dev/null || true
        extra=(GEMMA_JOB=4242)
    fi
    if [[ "$state" == S3_SYNCED || "$state" == RDS_LOADED ]]; then extra+=(S3_VERSION=20261218T150000Z); fi
    write_state "STATE=$state" FAILURES=1 "${extra[@]}"
    # Sunday of the same week: the week is reused, not reopened under today's date.
    WEEKLY_TODAY=2026_12_20 run_driver --build-and-publish --no-prompt
    assert_rc 0
    for i in "${!STEP_CALLS[@]}"; do
        if (( i < from )); then
            assert_not_called "${STEP_CALLS[$i]}"
        else
            assert_called "${STEP_CALLS[$i]}"
        fi
    done
    assert_state STATE PUBLISHED
    assert_state RUN_DATE 2026_12_18
    assert_state VERSION v4.18
    assert_state FAILURES 0
    assert_called "publish-bundle.sh v4.18 release_notes/SUMMARY-v4.18.md"
    assert_called "--release-date 2026-12-18"
}

run_test test_no_state_file_runs_every_step_to_published
run_test test_no_flag_run_opens_the_week_and_skip_ingest_limits_kgc
run_test test_finished_week_is_left_alone PUBLISHED
run_test test_finished_week_is_left_alone NO_RELEASE
for state in "${STEP_STATES[@]}"; do
    run_test test_resume_runs_only_the_remaining_steps "$state"
done
finish_tests
