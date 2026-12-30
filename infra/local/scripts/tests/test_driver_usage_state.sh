#!/usr/bin/env bash
# Driver tests: usage errors (exit 2, never counted) and invalid state files
# (exit 1, alert, never overwritten or executed) (acceptance 15, 16).
source "$(dirname "${BASH_SOURCE[0]}")/harness.sh"

# ---------------------------------------------------------------------------
# Usage errors
# ---------------------------------------------------------------------------
test_date_or_version_with_an_open_week_is_refused() {
    local today="$1"; shift
    seed_outputs KGC_DONE
    write_state STATE=KGC_DONE FAILURES=1
    snapshot_state
    WEEKLY_TODAY="$today" run_driver --no-prompt "$@"
    assert_rc 2
    assert_no_calls
    assert_no_alert
    assert_state_unchanged
}

test_date_with_a_finished_week_in_the_same_week_is_refused() {
    write_state STATE=PUBLISHED FAILURES=0
    snapshot_state
    WEEKLY_TODAY=2026_12_20 run_driver --no-prompt --date 2026_12_19
    assert_rc 2
    assert_state_unchanged
}

test_bad_arguments_are_usage_errors() {
    write_state STATE=KGC_DONE FAILURES=1
    snapshot_state
    WEEKLY_TODAY=2026_12_19 run_driver --no-prompt "$@"
    assert_rc 2
    assert_no_calls
    assert_state_unchanged
    assert_log "Usage error"
}

test_version_not_above_the_published_one_is_refused() {
    write_state RUN_DATE=2026_12_11 VERSION=v4.30 STATE=PUBLISHED
    snapshot_state
    run_driver --ie-only --no-prompt --version "$1"
    assert_rc 2
    assert_log "not higher than the last published v4.30"
    assert_no_calls
    assert_state_unchanged
}

test_version_above_the_published_one_is_used() {
    write_state RUN_DATE=2026_12_11 VERSION=v4.30 STATE=PUBLISHED
    run_driver --ie-only --no-prompt --version "$1"
    assert_rc 0
    assert_state RUN_DATE 2026_12_18
    assert_state VERSION "$1"
}

test_version_with_an_existing_summary_is_refused() {
    local state="$1"
    if [[ "$state" != none ]]; then write_state RUN_DATE=2026_12_11 VERSION=v4.16 "STATE=$state"; fi
    run_driver --ie-only --no-prompt --version v4.17
    assert_rc 2
    assert_log "already has release notes"
    assert_no_calls
    if [[ "$state" == none ]]; then assert_no_file "$WEEKLY_STATE_FILE"; else assert_state VERSION v4.16; fi
}

# WEEKLY_TODAY is a test seam: .env must not freeze the date.
test_weekly_today_from_dot_env_is_ignored() {
    local from_process="$1" before
    echo "WEEKLY_TODAY=2020_01_03" > "$REPO/.env"
    if [[ "$from_process" == unset ]]; then unset WEEKLY_TODAY; fi
    before="$(date -u +%Y_%m_%d)"
    run_driver --ie-only --no-prompt
    assert_rc 0
    if [[ "$from_process" == unset ]]; then
        [[ "$(state_value RUN_DATE)" == "$before" || "$(state_value RUN_DATE)" == "$(date -u +%Y_%m_%d)" ]] \
            || fail "RUN_DATE $(state_value RUN_DATE) is not today's UTC date"
    else
        assert_state RUN_DATE 2026_12_18
    fi
}

# A far-off TZ makes the local date differ from the UTC one for half the day.
test_today_defaults_to_the_utc_date() {
    local before after run_date
    unset WEEKLY_TODAY
    before="$(date -u +%Y_%m_%d)"
    TZ="$1" run_driver --ie-only --no-prompt
    after="$(date -u +%Y_%m_%d)"
    assert_rc 0
    run_date="$(state_value RUN_DATE)"
    [[ "$run_date" == "$before" || "$run_date" == "$after" ]] \
        || fail "RUN_DATE $run_date is not the UTC date $before"
}

test_bad_date_without_a_state_file_creates_nothing() {
    WEEKLY_TODAY=2026_12_19 run_driver --no-prompt --date "$1"
    assert_rc 2
    assert_no_file "$WEEKLY_STATE_FILE"
    assert_no_calls
}

# ---------------------------------------------------------------------------
# Invalid state files
# ---------------------------------------------------------------------------
test_invalid_state_file_is_left_alone() {
    local content="$1"
    content="${content//@T@/$T}"
    printf '%s\n' "$content" > "$WEEKLY_STATE_FILE"
    snapshot_state
    run_driver --build-and-publish --no-prompt
    assert_rc 1
    assert_alert "is invalid"
    assert_no_calls
    assert_no_file "$T/pwned"
    assert_state_unchanged
}

GOOD=$'RUN_DATE=2026_12_18\nVERSION=v4.18\nSTATE=KGC_DONE\nGEMMA_JOB=\nS3_VERSION=\nFAILURES=0'

run_test test_date_or_version_with_an_open_week_is_refused 2026_12_19 --date 2026_12_19
run_test test_date_or_version_with_an_open_week_is_refused 2026_12_19 --version v5.0
# A new Friday abandons the open week: still an unfinished week, so refused.
run_test test_date_or_version_with_an_open_week_is_refused 2026_12_25 --date 2026_12_25
run_test test_date_with_a_finished_week_in_the_same_week_is_refused
run_test test_bad_arguments_are_usage_errors --date 2026_02_30
run_test test_bad_arguments_are_usage_errors --date 2026-12-19
run_test test_bad_arguments_are_usage_errors --version 5.0
run_test test_bad_arguments_are_usage_errors --date
run_test test_bad_arguments_are_usage_errors --bogus
run_test test_bad_arguments_are_usage_errors --publish --ie-only
run_test test_bad_arguments_are_usage_errors --dry-run --build-and-publish
run_test test_bad_arguments_are_usage_errors --publish --version v5.0
run_test test_version_not_above_the_published_one_is_refused v4.30
run_test test_version_not_above_the_published_one_is_refused v4.29
run_test test_version_not_above_the_published_one_is_refused v3.99
run_test test_version_above_the_published_one_is_used v4.31
run_test test_version_above_the_published_one_is_used v5.0
run_test test_version_with_an_existing_summary_is_refused none
run_test test_version_with_an_existing_summary_is_refused NO_RELEASE
run_test test_weekly_today_from_dot_env_is_ignored set
run_test test_weekly_today_from_dot_env_is_ignored unset
run_test test_today_defaults_to_the_utc_date Etc/GMT-14
run_test test_today_defaults_to_the_utc_date Etc/GMT+12
run_test test_bad_date_without_a_state_file_creates_nothing 2026_12_20
run_test test_bad_date_without_a_state_file_creates_nothing 2026_12_17
run_test test_bad_date_without_a_state_file_creates_nothing 2026_13_01
run_test test_invalid_state_file_is_left_alone "${GOOD/STATE=KGC_DONE/STATE=HALF_DONE}"
run_test test_invalid_state_file_is_left_alone "${GOOD/VERSION=v4.18/VERSION=4.18}"
run_test test_invalid_state_file_is_left_alone "${GOOD/FAILURES=0/FAILURES=-1}"
run_test test_invalid_state_file_is_left_alone "${GOOD/GEMMA_JOB=/GEMMA_JOB=12a}"
run_test test_invalid_state_file_is_left_alone "${GOOD/STATE=KGC_DONE/STATE=GEMMA_QUEUED}"
run_test test_invalid_state_file_is_left_alone "${GOOD/STATE=KGC_DONE/STATE=S3_SYNCED}"
run_test test_invalid_state_file_is_left_alone "${GOOD/$'\nFAILURES=0'/}"
run_test test_invalid_state_file_is_left_alone "$GOOD"$'\nEXTRA=1'
run_test test_invalid_state_file_is_left_alone "$GOOD"$'\nFAILURES=0'
run_test test_invalid_state_file_is_left_alone "$GOOD"$'\njust text'
run_test test_invalid_state_file_is_left_alone \
    "${GOOD/RUN_DATE=2026_12_18/RUN_DATE=2026_12_18; touch @T@/pwned}"
run_test test_invalid_state_file_is_left_alone "${GOOD/GEMMA_JOB=/GEMMA_JOB=\$(touch @T@/pwned)}"
run_test test_invalid_state_file_is_left_alone "${GOOD/VERSION=v4.18/VERSION=v4.18 \`touch @T@/pwned\`}"
finish_tests
