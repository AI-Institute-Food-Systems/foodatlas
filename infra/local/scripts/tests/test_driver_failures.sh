#!/usr/bin/env bash
# Driver tests: FAILURES counting, the alert threshold and the alert hook
# (acceptance 12).
source "$(dirname "${BASH_SOURCE[0]}")/harness.sh"

kgc_done_week() {
    seed_outputs KGC_DONE
    write_state STATE=KGC_DONE "$@"
}

test_failing_non_final_command_stops_the_step() {
    kgc_done_week
    FAKE_UV_FAIL=render_newsletter run_driver --no-prompt
    assert_rc 1
    assert_called "render_newsletter.py"
    assert_not_called "render_summary.py"
    assert_state STATE KGC_DONE
    assert_state FAILURES 1
    assert_no_alert
}

test_reaching_the_threshold_alerts() {
    kgc_done_week FAILURES=1
    FAKE_UV_FAIL=render_newsletter run_driver --no-prompt
    assert_rc 1
    assert_state FAILURES 2
    assert_alert "RUN_DATE=2026_12_18 VERSION=v4.18 STATE=KGC_DONE FAILURES=2"
    assert_alert "2 runs in a row failed at KGC_DONE"
    assert_alert "log=$SCRIPTS/logs/weekly/2026_12_18/pipeline.log"
    assert_eq "$(wc -l < "$T/alert_cmd.log")" 1 "alert command calls"
    grep -qF "2 runs in a row failed at KGC_DONE" "$T/alert_cmd.log" || fail "alert command got another message"
}

test_every_failure_past_the_threshold_alerts() {
    kgc_done_week FAILURES=4
    FAKE_UV_FAIL=render_newsletter run_driver --no-prompt
    assert_rc 1
    assert_state FAILURES 5
    assert_alert "5 runs in a row failed"
}

test_threshold_comes_from_the_environment() {
    kgc_done_week FAILURES=1
    FAKE_UV_FAIL=render_newsletter WEEKLY_ALERT_AFTER=3 run_driver --no-prompt
    assert_rc 1
    assert_state FAILURES 2
    assert_no_alert
}

test_failing_alert_command_keeps_the_exit_status() {
    kgc_done_week FAILURES=1
    FAKE_UV_FAIL=render_newsletter WEEKLY_ALERT_CMD=false run_driver --no-prompt
    assert_rc 1
    assert_alert "2 runs in a row failed"
    assert_log "alert command failed"
}

test_failing_alert_command_does_not_fail_a_good_run() {
    seed_outputs IE_DONE 2026_12_11
    write_state RUN_DATE=2026_12_11 STATE=IE_DONE
    WEEKLY_ALERT_CMD="false --ignored" run_driver --ie-only --no-prompt
    assert_rc 0
    assert_alert "abandoned week 2026_12_11"
    assert_log "alert command failed"
    assert_state RUN_DATE 2026_12_18
}

test_advancing_resets_failures() {
    kgc_done_week FAILURES=3
    run_driver --no-prompt
    assert_rc 0
    assert_state STATE NOTES_DONE
    assert_state FAILURES 0
}

test_run_that_advances_then_fails_leaves_zero() {
    seed_outputs GEMMA_DONE
    write_state STATE=GEMMA_DONE FAILURES=1
    FAKE_UV_FAIL=render_newsletter run_driver --no-prompt
    assert_rc 1
    assert_state STATE KGC_DONE
    assert_state FAILURES 0
    assert_no_alert
    assert_log "Run failed (exit 1) at STATE=KGC_DONE after moving the week on"
}

test_failures_with_leading_zero_count_in_base_ten() {
    kgc_done_week FAILURES=08
    FAKE_UV_FAIL=render_newsletter run_driver --no-prompt
    assert_rc 1
    assert_state FAILURES 9
}

test_at_most_one_alert_per_run() {
    seed_outputs S3_SYNCED
    write_state STATE=S3_SYNCED S3_VERSION=20261218T150000Z FAILURES=1
    printf '%s' 20261219T090000Z > "$T/s3/outputs/LATEST"
    run_driver --build-and-publish --no-prompt
    assert_rc 1
    assert_state FAILURES 2
    assert_eq "$(wc -l < "$T/alerts.log")" 1 "alert lines"
    assert_alert "production was changed outside this run"
    assert_log "Alert not sent (one per run)"
}

test_opening_a_week_counts_as_an_advance() {
    write_state RUN_DATE=2026_12_11 STATE=PUBLISHED FAILURES=3
    FAKE_UV_FAIL="--stages 1:3" run_driver --ie-only --no-prompt
    assert_rc 1
    assert_state RUN_DATE 2026_12_18
    assert_state STATE STARTED
    assert_state FAILURES 0
    assert_no_alert
}

# alert_on_failure COMMAND... — a failing KGC_DONE run reaching the threshold.
alert_on_failure() {
    kgc_done_week FAILURES=1
    FAKE_UV_FAIL=render_newsletter WEEKLY_ALERT_CMD="$*" run_driver --no-prompt
    assert_rc 1
}

test_alert_command_is_a_shell_command_line() {
    printf '#!/usr/bin/env bash\nprintf "[%%s]\\n" "$@" > "%s"\n' "$T/args.log" > "$T/print_args"
    chmod +x "$T/print_args"
    alert_on_failure "'$T/print_args' --title 'two words'"
    assert_eq "$(sed -n 1,2p "$T/args.log")" $'[--title]\n[two words]' "quoted arguments"
    grep -qF "reason: 2 runs in a row failed" "$T/args.log" || fail "message not the last argument"
}

test_alert_command_runs_without_the_lock() {
    printf '#!/usr/bin/env bash\nif [[ -e /proc/$$/fd/9 ]]; then echo open; else echo closed; fi > "%s"\n' \
        "$T/fd9.log" > "$T/check_fd9"
    chmod +x "$T/check_fd9"
    alert_on_failure "$T/check_fd9"
    assert_eq "$(cat "$T/fd9.log")" closed "lock fd in the alert command"
}

test_hanging_alert_command_is_cut_off() {
    printf '#!/usr/bin/env bash\nexec sleep 30\n' > "$T/hang"
    chmod +x "$T/hang"
    local started=$SECONDS
    WEEKLY_ALERT_TIMEOUT=1 alert_on_failure "$T/hang"
    (( SECONDS - started < 15 )) || fail "alert command was not cut off"
    assert_log "alert command failed or timed out"
}

test_settings_may_come_from_dot_env() {
    unset WEEKLY_ALERT_CMD
    printf 'WEEKLY_ALERT_CMD="%s"\nWEEKLY_ALERT_AFTER=1\n' "$T/record_alert" > "$REPO/.env"
    kgc_done_week
    FAKE_UV_FAIL=render_newsletter run_driver --no-prompt
    assert_rc 1
    grep -qF "1 runs in a row failed" "$T/alert_cmd.log" || fail "alert command from .env not used"
}

test_invalid_setting_from_dot_env_is_a_usage_error() {
    echo "WEEKLY_ALERT_AFTER=two" > "$REPO/.env"
    kgc_done_week FAILURES=1
    snapshot_state
    run_driver --no-prompt
    assert_rc 2
    assert_no_calls
    assert_state_unchanged
}

test_missing_environment_counts_as_a_failure() {
    kgc_done_week
    touch "$T/s3/sts.fail"
    run_driver --build-and-publish --no-prompt
    assert_rc 1
    assert_log "valid AWS credentials"
    assert_not_called "uv "
    assert_state FAILURES 1
}

run_test test_failing_non_final_command_stops_the_step
run_test test_reaching_the_threshold_alerts
run_test test_every_failure_past_the_threshold_alerts
run_test test_threshold_comes_from_the_environment
run_test test_failing_alert_command_keeps_the_exit_status
run_test test_failing_alert_command_does_not_fail_a_good_run
run_test test_advancing_resets_failures
run_test test_run_that_advances_then_fails_leaves_zero
run_test test_failures_with_leading_zero_count_in_base_ten
run_test test_at_most_one_alert_per_run
run_test test_missing_environment_counts_as_a_failure
run_test test_opening_a_week_counts_as_an_advance
run_test test_alert_command_is_a_shell_command_line
run_test test_alert_command_runs_without_the_lock
run_test test_hanging_alert_command_is_cut_off
run_test test_settings_may_come_from_dot_env
run_test test_invalid_setting_from_dot_env_is_a_usage_error
finish_tests
