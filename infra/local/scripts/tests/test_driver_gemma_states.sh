#!/usr/bin/env bash
# Driver tests: IE_DONE and GEMMA_QUEUED against the fake Gemma library,
# including failed statuses and garbage output (acceptance 5, 6).
source "$(dirname "${BASH_SOURCE[0]}")/harness.sh"

JSON_PATH=""

queued_week() {
    seed_outputs GEMMA_QUEUED
    write_state STATE=GEMMA_QUEUED GEMMA_JOB=4242 FAILURES=1
    JSON_PATH="$IE/outputs/extraction/2026_12_18/extraction_predicted.json"
    mkdir -p "${JSON_PATH%/*}"
}

ie_done_week() {
    seed_outputs IE_DONE
    write_state STATE=IE_DONE FAILURES=1
}

# force FUNCTION rc|out VALUE — script the fake Gemma library.
force() {
    printf '%s\n' "$3" > "$T/gemma/$1.$2"
}

# ---------------------------------------------------------------------------
# GEMMA_QUEUED
# ---------------------------------------------------------------------------
test_queued_job_listed_is_waited_on_not_resubmitted() {
    queued_week
    echo "4242 2026_12_18" > "$T/gemma/jobs"
    run_driver --ie-only --no-prompt
    assert_rc 0
    assert_called "gemma_wait 4242"
    assert_not_called "gemma_submit"
    assert_state STATE GEMMA_DONE
    assert_state FAILURES 0
}

test_queued_job_gone_with_json_advances() {
    queued_week
    echo '[]' > "$JSON_PATH"
    run_driver --ie-only --no-prompt
    assert_rc 0
    assert_not_called "gemma_wait"
    assert_not_called "gemma_submit"
    assert_state STATE GEMMA_DONE
}

test_queued_job_gone_without_json_is_resubmitted_once() {
    queued_week
    run_driver --ie-only --no-prompt
    assert_rc 0
    assert_called "gemma_failure_log 4242"
    assert_calls "gemma_submit" 1
    assert_called "gemma_wait 5000"
    assert_state STATE GEMMA_DONE
    assert_state GEMMA_JOB 5000
}

test_resubmitted_job_failing_too_stops_with_new_job_recorded() {
    queued_week
    printf 'fail\n' > "$T/gemma/outcomes"
    run_driver --ie-only --no-prompt
    assert_rc 1
    assert_calls "gemma_submit" 1
    assert_called "gemma_failure_log 5000"
    assert_state STATE GEMMA_QUEUED
    assert_state GEMMA_JOB 5000
    assert_state FAILURES 2
}

test_queued_job_gone_but_week_has_another_job_attaches() {
    queued_week
    echo "4343 2026_12_18" > "$T/gemma/jobs"
    run_driver --ie-only --no-prompt
    assert_rc 0
    assert_called "gemma_wait 4343"
    assert_not_called "gemma_submit"
    assert_not_called "gemma_failure_log"
    assert_state STATE GEMMA_DONE
    assert_state GEMMA_JOB 4343
}

test_attached_job_id_is_recorded_before_waiting() {
    queued_week
    echo "4343 2026_12_18" > "$T/gemma/jobs"
    force gemma_wait rc 3
    run_driver --ie-only --no-prompt
    assert_rc 1
    assert_state STATE GEMMA_QUEUED
    assert_state GEMMA_JOB 4343
}

test_wait_limit_exits_without_cancelling() {
    queued_week
    echo "4242 2026_12_18" > "$T/gemma/jobs"
    force gemma_wait rc 3
    run_driver --build-and-publish --no-prompt
    assert_rc 1
    assert_log "still queued or running"
    assert_calls "gemma_wait" 1
    assert_not_called "gemma_cancel"
    assert_not_called "gemma_submit"
    assert_state STATE GEMMA_QUEUED
    assert_state GEMMA_JOB 4242
    assert_state FAILURES 2
}

test_squeue_error_never_submits() {
    local fn="$1"
    queued_week
    force "$fn" rc 2
    run_driver --ie-only --no-prompt
    assert_rc 1
    assert_not_called "gemma_submit"
    assert_state STATE GEMMA_QUEUED
    assert_state FAILURES 2
}

test_wait_error_stops_the_run() {
    queued_week
    echo "4242 2026_12_18" > "$T/gemma/jobs"
    force gemma_wait rc 2
    run_driver --ie-only --no-prompt
    assert_rc 1
    assert_not_called "gemma_submit"
    assert_state STATE GEMMA_QUEUED
}

test_garbage_resubmit_output_is_not_recorded() {
    local output="$1"
    queued_week
    force gemma_submit out "$output"
    run_driver --ie-only --no-prompt
    assert_rc 1
    assert_state STATE GEMMA_QUEUED
    assert_state GEMMA_JOB 4242
    assert_log "invalid job ID"
}

# ---------------------------------------------------------------------------
# IE_DONE
# ---------------------------------------------------------------------------
test_ie_done_with_json_skips_gemma() {
    ie_done_week
    mkdir -p "$IE/outputs/extraction/2026_12_18"
    echo '[]' > "$IE/outputs/extraction/2026_12_18/extraction_predicted.json"
    run_driver --ie-only --no-prompt
    assert_rc 0
    assert_not_called "gemma_submit"
    assert_not_called "gemma_write_empty_marker"
    assert_state STATE GEMMA_DONE
}

test_ie_done_attaches_to_a_job_submitted_before_a_crash() {
    ie_done_week
    echo "4545 2026_12_18" > "$T/gemma/jobs"
    run_driver --ie-only --no-prompt
    assert_rc 0
    assert_not_called "gemma_submit"
    assert_called "gemma_wait 4545"
    assert_state STATE GEMMA_DONE
    assert_state GEMMA_JOB 4545
}

test_ie_done_without_sentences_ends_the_week_without_release() {
    ie_done_week
    printf 'pmcid\tsentence\n\n' \
        > "$IE/outputs/filtering/2026_12_18/filtered_sentences/information_extraction_input.tsv"
    run_driver --build-and-publish --no-prompt
    assert_rc 0
    assert_called "gemma_write_empty_marker 2026_12_18"
    assert_not_called "gemma_submit"
    assert_not_called "@backend/kgc"
    assert_state STATE NO_RELEASE
    assert_state VERSION v4.18
    assert_state FAILURES 0
}

test_ie_done_bad_gemma_output_records_nothing() {
    local fn="$1" mode="$2" value="$3"
    ie_done_week
    if [[ "$fn" == gemma_write_empty_marker ]]; then
        printf 'pmcid\tsentence\n' \
            > "$IE/outputs/filtering/2026_12_18/filtered_sentences/information_extraction_input.tsv"
    fi
    force "$fn" "$mode" "$value"
    run_driver --ie-only --no-prompt
    assert_rc 1
    assert_state STATE IE_DONE
    assert_state GEMMA_JOB ""
    assert_state FAILURES 2
    if [[ "$fn" != gemma_submit ]]; then assert_not_called "gemma_submit"; fi
}

run_test test_queued_job_listed_is_waited_on_not_resubmitted
run_test test_queued_job_gone_with_json_advances
run_test test_queued_job_gone_without_json_is_resubmitted_once
run_test test_resubmitted_job_failing_too_stops_with_new_job_recorded
run_test test_queued_job_gone_but_week_has_another_job_attaches
run_test test_attached_job_id_is_recorded_before_waiting
run_test test_wait_limit_exits_without_cancelling
run_test test_squeue_error_never_submits gemma_job_active
run_test test_squeue_error_never_submits gemma_find_job
run_test test_wait_error_stops_the_run
run_test test_garbage_resubmit_output_is_not_recorded "Submitted batch job 77"
run_test test_garbage_resubmit_output_is_not_recorded ""
run_test test_ie_done_with_json_skips_gemma
run_test test_ie_done_attaches_to_a_job_submitted_before_a_crash
run_test test_ie_done_without_sentences_ends_the_week_without_release
run_test test_ie_done_bad_gemma_output_records_nothing gemma_input_sentences out "3 sentences"
run_test test_ie_done_bad_gemma_output_records_nothing gemma_input_sentences rc 1
run_test test_ie_done_bad_gemma_output_records_nothing gemma_find_job out "job 12"
run_test test_ie_done_bad_gemma_output_records_nothing gemma_find_job rc 2
run_test test_ie_done_bad_gemma_output_records_nothing gemma_submit out ""
run_test test_ie_done_bad_gemma_output_records_nothing gemma_submit out "12;cluster"
run_test test_ie_done_bad_gemma_output_records_nothing gemma_submit rc 1
run_test test_ie_done_bad_gemma_output_records_nothing gemma_write_empty_marker rc 1
finish_tests
