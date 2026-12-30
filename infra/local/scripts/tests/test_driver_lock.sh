#!/usr/bin/env bash
# Driver tests: the flock lock and the stalled-run alert (acceptance 4).
source "$(dirname "${BASH_SOURCE[0]}")/harness.sh"

# The test's subshell holds the lock, as a live run would.
hold_lock() {
    exec 8>>"$WEEKLY_LOCK_FILE"
    flock -n 8 || fail "could not take the lock for the test"
}

# age_week_files HOURS — state file and the week's logs last written HOURS ago.
age_week_files() {
    local logs="$SCRIPTS/logs/weekly/2026_12_18"
    mkdir -p "$logs"
    echo "progress" > "$logs/pipeline.log"
    echo "job output" > "$logs/gemma_4242.out"
    touch -d "$1 hours ago" "$WEEKLY_STATE_FILE" "$logs/pipeline.log" "$logs/gemma_4242.out"
}

test_held_lock_exits_without_doing_anything() {
    seed_outputs IE_DONE
    write_state STATE=IE_DONE
    snapshot_state
    hold_lock
    run_driver --build-and-publish --no-prompt
    assert_rc 0
    assert_no_calls
    assert_state_unchanged
    assert_no_alert
    assert_log "Another weekly run holds"
}

test_held_lock_on_a_stalled_week_alerts() {
    seed_outputs GEMMA_QUEUED
    write_state STATE=GEMMA_QUEUED GEMMA_JOB=4242 FAILURES=1
    age_week_files 31
    snapshot_state
    hold_lock
    run_driver --build-and-publish --no-prompt
    assert_rc 0
    assert_no_calls
    assert_state_unchanged
    assert_alert "looks stalled"
    assert_alert "STATE=GEMMA_QUEUED FAILURES=1"
    grep -qF "looks stalled" "$T/alert_cmd.log" || fail "alert command not called"
}

test_held_lock_with_fresh_week_log_does_not_alert() {
    seed_outputs GEMMA_QUEUED
    write_state STATE=GEMMA_QUEUED GEMMA_JOB=4242
    age_week_files 40
    # gemma_wait logs every poll: a long queue wait is progress, not a stall.
    touch "$SCRIPTS/logs/weekly/2026_12_18/pipeline.log"
    hold_lock
    run_driver --build-and-publish --no-prompt
    assert_rc 0
    assert_no_alert
}

test_held_lock_within_the_stall_limit_does_not_alert() {
    seed_outputs IE_DONE
    write_state STATE=IE_DONE
    age_week_files 29
    hold_lock
    run_driver --build-and-publish --no-prompt
    assert_rc 0
    assert_no_alert
}

test_stall_limit_comes_from_the_environment() {
    seed_outputs IE_DONE
    write_state STATE=IE_DONE
    age_week_files 3
    hold_lock
    WEEKLY_STALL_HOURS=2 run_driver --build-and-publish --no-prompt
    assert_rc 0
    assert_alert "looks stalled"
}

test_held_lock_on_a_finished_week_never_alerts() {
    write_state STATE=NO_RELEASE
    age_week_files 100
    hold_lock
    run_driver --build-and-publish --no-prompt
    assert_rc 0
    assert_no_alert
}

test_leftover_lock_file_does_not_block() {
    seed_outputs KGC_DONE
    write_state STATE=KGC_DONE
    echo 12345 > "$WEEKLY_LOCK_FILE"
    run_driver --no-prompt
    assert_rc 0
    assert_state STATE NOTES_DONE
    assert_called "render_summary.py --version v4.18"
    assert_eq "$(cat "$WEEKLY_LOCK_FILE")" 12345 "lock file kept as it was"
}

test_lock_is_released_when_the_run_ends() {
    seed_outputs KGC_DONE
    write_state STATE=KGC_DONE
    run_driver --no-prompt
    assert_rc 0
    assert_file "$WEEKLY_LOCK_FILE"
    flock -n "$WEEKLY_LOCK_FILE" true || fail "lock still held after the run"
}

run_test test_held_lock_exits_without_doing_anything
run_test test_held_lock_on_a_stalled_week_alerts
run_test test_held_lock_with_fresh_week_log_does_not_alert
run_test test_held_lock_within_the_stall_limit_does_not_alert
run_test test_stall_limit_comes_from_the_environment
run_test test_held_lock_on_a_finished_week_never_alerts
run_test test_leftover_lock_file_does_not_block
run_test test_lock_is_released_when_the_run_ends
finish_tests
