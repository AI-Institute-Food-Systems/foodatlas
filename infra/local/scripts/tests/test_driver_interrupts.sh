#!/usr/bin/env bash
# Driver tests: runs killed by a signal or by SIGKILL count as failed runs —
# through the signal traps, or through the attempt file the next run finds.
source "$(dirname "${BASH_SOURCE[0]}")/harness.sh"

ATTEMPT=""

kgc_done_week() {
    seed_outputs KGC_DONE
    write_state STATE=KGC_DONE "$@"
    ATTEMPT="$WEEKLY_STATE_FILE.attempt"
}

# The killed driver's children may hold the lock's fd for a moment longer.
wait_for_lock_release() {
    local tries
    for tries in $(seq 50); do
        if flock -n "$WEEKLY_LOCK_FILE" true; then return 0; fi
        sleep 0.1
    done
    fail "lock still held after $tries tries"
}

test_signal_ends_the_run_as_a_counted_failure() {
    local signal="$1" status="$2"
    kgc_done_week FAILURES=1
    FAKE_UV_SIGNAL="$signal" FAKE_UV_SIGNAL_AT=render_newsletter run_driver --no-prompt
    assert_rc "$status"
    assert_not_called "render_summary.py"
    assert_state STATE KGC_DONE
    assert_state FAILURES 2
    assert_alert "2 runs in a row failed at KGC_DONE (last: exit $status)"
    assert_no_file "$ATTEMPT"
}

test_run_killed_without_traps_is_counted_by_the_next_run() {
    kgc_done_week FAILURES=1
    FAKE_UV_SIGNAL=KILL FAKE_UV_SIGNAL_AT=render_newsletter run_driver --no-prompt
    assert_rc 137
    assert_state FAILURES 1
    assert_eq "$(cat "$ATTEMPT")" "2026_12_18 KGC_DONE" "attempt file of the killed run"
    wait_for_lock_release
    FAKE_UV_FAIL=render_newsletter run_driver --no-prompt
    assert_rc 1
    assert_state STATE KGC_DONE
    assert_state FAILURES 3
    assert_alert "2 runs in a row failed at KGC_DONE (last: killed without cleanup)"
    assert_no_file "$ATTEMPT"
}

test_killed_run_that_had_moved_the_week_on_is_not_counted() {
    seed_outputs GEMMA_DONE
    write_state STATE=GEMMA_DONE
    ATTEMPT="$WEEKLY_STATE_FILE.attempt"
    FAKE_UV_SIGNAL=KILL FAKE_UV_SIGNAL_AT=render_newsletter run_driver --no-prompt
    assert_rc 137
    assert_state STATE KGC_DONE
    wait_for_lock_release
    FAKE_UV_FAIL=render_newsletter run_driver --no-prompt
    assert_rc 1
    assert_log "not counted"
    assert_state FAILURES 1
}

test_leftover_attempt_without_a_state_file_is_not_counted() {
    echo "- -" > "$WEEKLY_STATE_FILE.attempt"
    run_driver --ie-only --no-prompt
    assert_rc 0
    assert_log "not counted"
    assert_state FAILURES 0
    assert_no_file "$WEEKLY_STATE_FILE.attempt"
}

test_finished_run_leaves_no_attempt_file() {
    kgc_done_week
    run_driver --no-prompt
    assert_rc 0
    assert_no_file "$ATTEMPT"
}

test_dry_run_leaves_the_attempt_file_of_a_killed_run_alone() {
    seed_outputs NOTES_DONE
    write_state STATE=NOTES_DONE
    echo "2026_12_18 NOTES_DONE" > "$WEEKLY_STATE_FILE.attempt"
    snapshot_state
    run_driver --dry-run
    assert_rc 0
    assert_state_unchanged
    assert_eq "$(cat "$WEEKLY_STATE_FILE.attempt")" "2026_12_18 NOTES_DONE" "attempt file"
}

test_stale_temp_files_are_removed_under_the_lock() {
    write_state STATE=PUBLISHED S3_VERSION=20261218T150000Z
    echo half > "$WEEKLY_STATE_FILE.tmp.abc123"
    run_driver --build-and-publish --no-prompt
    assert_rc 0
    assert_no_file "$WEEKLY_STATE_FILE.tmp.abc123"
}

# Called directly: run_driver would flag the holder's temp file as a leftover.
test_held_lock_leaves_the_holders_temp_file_alone() {
    write_state STATE=IE_DONE
    seed_outputs IE_DONE
    echo half > "$WEEKLY_STATE_FILE.tmp.abc123"
    exec 8>>"$WEEKLY_LOCK_FILE"
    flock -n 8 || fail "could not take the lock for the test"
    RC=0
    bash "$SCRIPTS/run_weekly.sh" --build-and-publish --no-prompt </dev/null >"$T/stdout" 2>"$T/stderr" || RC=$?
    assert_rc 0
    assert_log "Another weekly run holds"
    assert_file "$WEEKLY_STATE_FILE.tmp.abc123"
    rm "$WEEKLY_STATE_FILE.tmp.abc123"
}

run_test test_held_lock_leaves_the_holders_temp_file_alone
run_test test_signal_ends_the_run_as_a_counted_failure TERM 143
run_test test_signal_ends_the_run_as_a_counted_failure INT 130
run_test test_signal_ends_the_run_as_a_counted_failure HUP 129
run_test test_run_killed_without_traps_is_counted_by_the_next_run
run_test test_killed_run_that_had_moved_the_week_on_is_not_counted
run_test test_leftover_attempt_without_a_state_file_is_not_counted
run_test test_finished_run_leaves_no_attempt_file
run_test test_dry_run_leaves_the_attempt_file_of_a_killed_run_alone
run_test test_stale_temp_files_are_removed_under_the_lock
finish_tests
