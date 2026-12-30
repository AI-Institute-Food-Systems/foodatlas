#!/usr/bin/env bash
# gemma_find_job / gemma_job_active / gemma_wait / gemma_cancel against a
# scripted squeue (one line of output per call) and a stub scancel.
source "$(dirname "${BASH_SOURCE[0]}")/gemma_test_helpers.sh"

LISTED="4242|RUNNING|$JOB_NAME"
PENDING="4242|PENDING|$JOB_NAME"
OTHER="2415|PENDING|cctmlr_aifs"

capture() { OUT="$("$@")" && RC=0 || RC=$?; }

# Default state filter (finished jobs stay visible for MinJobAge with
# --states=all) and full-width names (%.8j would cut them to "gemma4-i").
test_every_squeue_call_has_the_exact_command_line() {
    script_stub squeue "$LISTED" "$LISTED" "$OTHER"
    capture gemma_find_job "$RUN_DATE"
    capture gemma_job_active 4242
    capture gemma_wait 4242
    script_stub squeue "$LISTED" "$OTHER"
    capture gemma_cancel 4242 "$RUN_DATE"
    assert_calls squeue 5
    assert_eq "$(grep '^squeue ' "$CALLS" | sort -u)" "squeue --me --noheader --format=%i|%T|%j" "squeue command line"
}

test_wait_and_cancel_reject_malformed_settings() {
    script_stub squeue "$LISTED"
    local value
    for value in 08 010 -1 "" 1h; do
        export GEMMA_WAIT_MAX="$value"
        capture gemma_wait 4242
        assert_eq "$RC" 2 "gemma_wait with GEMMA_WAIT_MAX='$value'"
        export GEMMA_WAIT_MAX=30 GEMMA_POLL_INTERVAL="$value"
        capture gemma_wait 4242
        assert_eq "$RC" 2 "gemma_wait with GEMMA_POLL_INTERVAL='$value'"
        capture gemma_cancel 4242 "$RUN_DATE"
        assert_eq "$RC" 2 "gemma_cancel with GEMMA_POLL_INTERVAL='$value'"
        export GEMMA_POLL_INTERVAL=0 GEMMA_CANCEL_WAIT="$value"
        capture gemma_cancel 4242 "$RUN_DATE"
        assert_eq "$RC" 2 "gemma_cancel with GEMMA_CANCEL_WAIT='$value'"
        export GEMMA_CANCEL_WAIT=30
    done
    assert_no_calls squeue scancel
}

# ---------------------------------------------------------------------------
# gemma_find_job
# ---------------------------------------------------------------------------
test_find_job_prints_the_matching_id() {
    script_stub squeue "$OTHER;$LISTED;77|RUNNING|gemma4-ie-2026_12_11;88|RUNNING|${JOB_NAME}-old"
    capture gemma_find_job "$RUN_DATE"
    assert_eq "$RC" 0 "exit"
    assert_eq "$OUT" 4242 "stdout"
    assert_contains "$CALLS" "squeue --me --noheader"
    assert_lacks "$CALLS" " -j"
}

test_find_job_prints_nothing_when_none_listed() {
    local queue
    for queue in "$OTHER" ""; do
        script_stub squeue "$queue"
        capture gemma_find_job "$RUN_DATE"
        assert_eq "$RC" 0 "exit for queue '$queue'"
        assert_eq "$OUT" "" "stdout for queue '$queue'"
    done
}

test_find_job_squeue_failure_is_an_error() {
    script_stub squeue FAIL
    capture gemma_find_job "$RUN_DATE"
    assert_eq "$RC" 2 "exit"
    assert_eq "$OUT" "" "stdout"
}

test_find_job_two_jobs_with_the_name_is_an_error() {
    script_stub squeue "$LISTED;4300|PENDING|$JOB_NAME"
    capture gemma_find_job "$RUN_DATE"
    assert_eq "$RC" 2 "exit"
    assert_eq "$OUT" "" "stdout"
    assert_contains "$LOG_DIR/pipeline.log" "4242 4300"
}

# ---------------------------------------------------------------------------
# gemma_job_active
# ---------------------------------------------------------------------------
test_job_active_matches_the_exact_id() {
    script_stub squeue "$OTHER;$PENDING"
    capture gemma_job_active 4242
    assert_eq "$RC" 0 "listed"
    local id
    for id in 424 42420 2416; do
        capture gemma_job_active "$id"
        assert_eq "$RC" 1 "exit for unlisted job $id"
    done
    assert_eq "$OUT" "" "stdout"
}

test_job_active_empty_id_is_not_listed() {
    capture gemma_job_active ""
    assert_eq "$RC" 1 "exit"
    assert_no_calls squeue
}

test_job_active_squeue_failure_is_an_error() {
    script_stub squeue FAIL
    capture gemma_job_active 4242
    assert_eq "$RC" 2 "exit"
}

# ---------------------------------------------------------------------------
# gemma_wait
# ---------------------------------------------------------------------------
test_wait_returns_once_the_job_leaves_the_queue() {
    script_stub squeue "$PENDING;$OTHER" "$LISTED" "$LISTED" "$OTHER"
    capture gemma_wait 4242
    assert_eq "$RC" 0 "exit"
    assert_eq "$OUT" "" "stdout"
    assert_calls squeue 4
    assert_contains "$LOG_DIR/pipeline.log" "Gemma job 4242: PENDING"
    assert_contains "$LOG_DIR/pipeline.log" "Gemma job 4242: RUNNING"
    assert_contains "$LOG_DIR/pipeline.log" "left the queue"
}

test_wait_never_listed_returns_at_once() {
    script_stub squeue "$OTHER"
    capture gemma_wait 4242
    assert_eq "$RC" 0 "exit"
    assert_calls squeue 1
}

test_wait_empty_id_returns_at_once() {
    capture gemma_wait ""
    assert_eq "$RC" 0 "exit"
    assert_no_calls squeue
}

test_wait_tolerates_four_squeue_failures() {
    script_stub squeue FAIL FAIL FAIL FAIL "$OTHER"
    capture gemma_wait 4242
    assert_eq "$RC" 0 "exit"
    assert_calls squeue 5
}

test_wait_gives_up_after_five_consecutive_failures() {
    script_stub squeue "$LISTED" FAIL
    capture gemma_wait 4242
    assert_eq "$RC" 2 "exit"
    assert_eq "$OUT" "" "stdout"
    assert_calls squeue 6
    assert_no_calls scancel
}

test_wait_failure_count_resets_when_squeue_recovers() {
    script_stub squeue FAIL FAIL FAIL FAIL "$LISTED" FAIL FAIL FAIL FAIL "$OTHER"
    capture gemma_wait 4242
    assert_eq "$RC" 0 "exit"
    assert_calls squeue 10
}

test_wait_returns_3_past_wait_max_and_leaves_the_job() {
    export GEMMA_WAIT_MAX=0
    script_stub squeue "$LISTED"
    capture gemma_wait 4242
    assert_eq "$RC" 3 "exit"
    assert_eq "$OUT" "" "stdout"
    assert_calls squeue 1
    assert_no_calls scancel
}

# $SECONDS ticks on whole wall-clock seconds, so the poll count varies; these
# bounds hold regardless: two 1 s sleeps put the third poll >= 2 s after the
# start, and returning 3 needs either a sleep or a first poll that took > 1 s.
test_wait_max_is_wall_clock_seconds() {
    export GEMMA_WAIT_MAX=2 GEMMA_POLL_INTERVAL=1
    script_stub squeue "$LISTED"
    local started_ms elapsed_ms polls
    started_ms=$(( $(date +%s%N) / 1000000 ))
    capture gemma_wait 4242
    elapsed_ms=$(( $(date +%s%N) / 1000000 - started_ms ))
    assert_eq "$RC" 3 "exit"
    polls="$(call_count squeue)"
    (( polls >= 1 && polls <= 3 )) || fail "expected at most 3 polls, got $polls"
    (( elapsed_ms >= 1000 )) || fail "returned 3 after ${elapsed_ms} ms, before waiting 1 s"
}

# ---------------------------------------------------------------------------
# gemma_cancel
# ---------------------------------------------------------------------------
test_cancel_not_listed_is_a_no_op() {
    script_stub squeue "$OTHER"
    capture gemma_cancel 4242 "$RUN_DATE"
    assert_eq "$RC" 0 "exit"
    assert_no_calls scancel
}

test_cancel_empty_id_is_a_no_op() {
    capture gemma_cancel "" "$RUN_DATE"
    assert_eq "$RC" 0 "exit"
    assert_no_calls squeue scancel
}

test_cancel_cancels_and_waits_until_gone() {
    script_stub squeue "$LISTED" "$LISTED" "4242|COMPLETING|$JOB_NAME" "$OTHER"
    capture gemma_cancel 4242 "$RUN_DATE"
    assert_eq "$RC" 0 "exit"
    assert_eq "$OUT" "" "stdout"
    assert_calls scancel 1
    assert_contains "$CALLS" "scancel 4242"
    assert_calls squeue 4
}

test_cancel_refuses_a_job_with_another_name() {
    local queue
    for queue in "4242|RUNNING|someone_elses_job" "4242|RUNNING|gemma4-ie-2026_12_11"; do
        script_stub squeue "$queue"
        capture gemma_cancel 4242 "$RUN_DATE"
        assert_eq "$RC" 2 "exit for '$queue'"
    done
    assert_no_calls scancel
}

test_cancel_squeue_failure_is_an_error() {
    script_stub squeue FAIL
    capture gemma_cancel 4242 "$RUN_DATE"
    assert_eq "$RC" 2 "exit"
    assert_no_calls scancel
}

test_cancel_scancel_failure_is_an_error() {
    script_stub squeue "$LISTED"
    echo 1 >"$STUB_STATE/scancel.rc"
    capture gemma_cancel 4242 "$RUN_DATE"
    assert_eq "$RC" 2 "exit"
}

test_cancel_still_listed_after_the_wait_is_an_error() {
    export GEMMA_CANCEL_WAIT=0
    script_stub squeue "$LISTED"
    capture gemma_cancel 4242 "$RUN_DATE"
    assert_eq "$RC" 2 "exit"
    assert_calls scancel 1
}

test_cancel_squeue_failure_after_scancel_is_an_error() {
    script_stub squeue "$LISTED" FAIL
    capture gemma_cancel 4242 "$RUN_DATE"
    assert_eq "$RC" 2 "exit"
    assert_calls scancel 1
}

run_test test_every_squeue_call_has_the_exact_command_line
run_test test_wait_and_cancel_reject_malformed_settings
run_test test_find_job_prints_the_matching_id
run_test test_find_job_prints_nothing_when_none_listed
run_test test_find_job_squeue_failure_is_an_error
run_test test_find_job_two_jobs_with_the_name_is_an_error
run_test test_job_active_matches_the_exact_id
run_test test_job_active_empty_id_is_not_listed
run_test test_job_active_squeue_failure_is_an_error
run_test test_wait_returns_once_the_job_leaves_the_queue
run_test test_wait_never_listed_returns_at_once
run_test test_wait_empty_id_returns_at_once
run_test test_wait_tolerates_four_squeue_failures
run_test test_wait_gives_up_after_five_consecutive_failures
run_test test_wait_failure_count_resets_when_squeue_recovers
run_test test_wait_returns_3_past_wait_max_and_leaves_the_job
run_test test_wait_max_is_wall_clock_seconds
run_test test_cancel_not_listed_is_a_no_op
run_test test_cancel_empty_id_is_a_no_op
run_test test_cancel_cancels_and_waits_until_gone
run_test test_cancel_refuses_a_job_with_another_name
run_test test_cancel_squeue_failure_is_an_error
run_test test_cancel_scancel_failure_is_an_error
run_test test_cancel_still_listed_after_the_wait_is_an_error
run_test test_cancel_squeue_failure_after_scancel_is_an_error
finish
