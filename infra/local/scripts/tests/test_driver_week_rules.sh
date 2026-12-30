#!/usr/bin/env bash
# Unit tests of the driver's week rules, called directly from the libraries in
# the tree under test: the abandon rule, Fridays, versions, state validation.
source "$(dirname "${BASH_SOURCE[0]}")/harness.sh"

load_libs() {
    source "$SCRIPTS/lib/weekly_state.sh"
    source "$SCRIPTS/lib/weekly_week.sh"
    source "$SCRIPTS/lib/weekly_gemma.sh"
    SCRIPT_DIR="$SCRIPTS" IE_DIR="$IE" KGC_DIR="$KGC" LOG_DIR="" DRY_RUN=""
    HAVE_STATE=true RUN_DATE=2026_12_11 VERSION=v4.30 GEMMA_JOB=4242 S3_VERSION="" FAILURES=0
    TODAY=2026_12_18 MODE=build ARG_DATE="" ARG_VERSION="" ALERT_SENT=false STATE_ADVANCED=false
}

# Prints yes/no, or "stopped" if the rule exited the run instead of answering.
abandon_verdict() {
    local verdict
    verdict="$( (if week_should_be_abandoned; then echo yes; else echo no; fi) 2>/dev/null )" || true
    echo "${verdict:-stopped}"
}

test_abandon_rule_without_a_listed_job_is_every_state_before_s3_synced() {
    load_libs
    local state expected
    for state in STARTED IE_DONE GEMMA_QUEUED GEMMA_DONE KGC_DONE NOTES_DONE S3_SYNCED RDS_LOADED; do
        expected=yes
        if [[ "$state" == S3_SYNCED || "$state" == RDS_LOADED ]]; then expected=no; fi
        STATE="$state"
        assert_eq "$(abandon_verdict)" "$expected" "abandon $state"
    done
}

test_abandon_rule_keeps_any_week_whose_job_is_listed() {
    load_libs
    local state
    for state in STARTED IE_DONE GEMMA_QUEUED GEMMA_DONE KGC_DONE NOTES_DONE; do
        STATE="$state"
        echo "4242 2026_12_11" > "$T/gemma/jobs"
        assert_eq "$(abandon_verdict)" no "$state, recorded job listed"
        echo "4343 2026_12_11" > "$T/gemma/jobs"
        assert_eq "$(abandon_verdict)" no "$state, unrecorded job of the week listed"
        echo "4444 2026_12_04" > "$T/gemma/jobs"
        assert_eq "$(abandon_verdict)" yes "$state, only another week's job listed"
    done
}

test_abandon_rule_keeps_a_week_whose_extraction_is_finished() {
    load_libs
    local state
    mkdir -p "$IE/outputs/extraction/2026_12_11"
    echo '[]' > "$IE/outputs/extraction/2026_12_11/extraction_predicted.json"
    for state in STARTED IE_DONE GEMMA_QUEUED GEMMA_DONE KGC_DONE NOTES_DONE; do
        STATE="$state"
        assert_eq "$(abandon_verdict)" no "$state with a finished extraction"
    done
    assert_not_called "gemma_job_active"
    assert_not_called "gemma_find_job"
}

test_version_helpers() {
    load_libs
    assert_eq "$(bump_version v4.9)" v4.10 "bump v4.9"
    version_above v4.10 v4.9 || fail "v4.10 > v4.9"
    version_above v5.0 v4.99 || fail "v5.0 > v4.99"
    if version_above v4.30 v4.30; then fail "v4.30 > v4.30"; fi
    if version_above v4.08 v4.9; then fail "v4.08 > v4.9"; fi
}

test_new_week_version_after_each_ending() {
    load_libs
    STATE=PUBLISHED VERSION=v4.30
    assert_eq "$(version_for_new_week)" v4.31 "published v4.30, summaries up to v4.17"
    echo x > "$KGC/release_notes/SUMMARY-v4.40.md"
    assert_eq "$(version_for_new_week)" v4.41 "published v4.30, summaries up to v4.40"
    STATE=NO_RELEASE
    assert_eq "$(version_for_new_week)" v4.30 "no release keeps its version"
    ARG_VERSION=v6.0
    assert_eq "$(version_for_new_week)" v6.0 "--version"
    HAVE_STATE=false ARG_VERSION=""
    assert_eq "$(version_for_new_week)" v4.41 "no state file"
}

test_state_write_validates_values_itself() {
    local bad rc
    load_libs
    write_state STATE=IE_DONE
    snapshot_state
    for bad in STATE=HALF_DONE VERSION=4.18 GEMMA_JOB=12a FAILURES=x RUN_DATE=2026_02_30; do
        STATE=KGC_DONE VERSION=v4.18 GEMMA_JOB="" FAILURES=0 RUN_DATE=2026_12_18
        printf -v "${bad%%=*}" '%s' "${bad#*=}"
        set +e
        ( save_state ) 2>/dev/null
        rc=$?
        set -e
        assert_eq "$rc" 1 "save_state with $bad"
        assert_state_unchanged
        assert_no_temp_files
    done
}

test_abandon_rule_without_a_recorded_job_only_looks_the_week_up() {
    load_libs
    STATE=IE_DONE GEMMA_JOB=""
    echo "4343 2026_12_11" > "$T/gemma/jobs"
    assert_eq "$(abandon_verdict)" no "unrecorded job listed"
    assert_not_called "gemma_job_active"
    assert_called "gemma_find_job 2026_12_11"
}

test_abandon_rule_stops_the_run_when_slurm_cannot_answer() {
    load_libs
    local state
    for state in IE_DONE GEMMA_QUEUED; do
        STATE="$state"
        GEMMA_JOB=""
        if [[ "$state" == GEMMA_QUEUED ]]; then
            GEMMA_JOB=4242
            echo 2 > "$T/gemma/gemma_job_active.rc"
            assert_eq "$(abandon_verdict)" stopped "$state, gemma_job_active status 2"
            rm "$T/gemma/gemma_job_active.rc"
        fi
        echo 2 > "$T/gemma/gemma_find_job.rc"
        assert_eq "$(abandon_verdict)" stopped "$state, gemma_find_job status 2"
        rm "$T/gemma/gemma_find_job.rc"
        echo "job 7" > "$T/gemma/gemma_find_job.out"
        assert_eq "$(abandon_verdict)" stopped "$state, gemma_find_job garbage"
        rm "$T/gemma/gemma_find_job.out"
    done
}

test_state_write_uses_a_temp_file_next_to_the_state_file() {
    load_libs
    STATE=KGC_DONE
    mv() { echo "$2" > "$T/mv_source"; command mv "$@"; }
    save_state
    local source
    source="$(cat "$T/mv_source")"
    assert_eq "${source%/*}" "${WEEKLY_STATE_FILE%/*}" "temp file directory"
    [[ "${source##*/}" == .weekly-state.tmp.* ]] || fail "temp file name: $source"
    assert_state STATE KGC_DONE
    assert_no_temp_files
}

test_failed_state_write_leaves_no_temp_file() {
    load_libs
    write_state STATE=IE_DONE
    snapshot_state
    STATE=KGC_DONE
    mv() { return 1; }
    set +e
    ( save_state ) 2>/dev/null
    local rc=$?
    set -e
    assert_eq "$rc" 1 "save_state status"
    unset -f mv
    assert_no_temp_files
    assert_state_unchanged
}

# The lead may narrow the rule; decide_week must then keep the week open.
test_week_spared_by_the_rule_stays_open() {
    load_libs
    STATE=GEMMA_QUEUED
    week_should_be_abandoned() { return 1; }
    abandon_week() { fail "abandon_week called"; }
    open_week() { fail "open_week called"; }
    decide_week 2>/dev/null
    assert_eq "$STATE/$RUN_DATE" "GEMMA_QUEUED/2026_12_11" "kept week"
}

test_last_friday_is_on_or_before_the_day() {
    load_libs
    local day expected
    for day in 2026_12_18:2026_12_18 2026_12_19:2026_12_18 2026_12_21:2026_12_18 \
               2026_12_24:2026_12_18 2027_01_01:2027_01_01 2027_01_03:2027_01_01; do
        expected="${day#*:}"
        assert_eq "$(last_friday "${day%%:*}")" "$expected" "last Friday of ${day%%:*}"
    done
}

test_new_week_is_due_from_the_next_friday() {
    load_libs
    RUN_DATE=2026_12_18
    for TODAY in 2026_12_18 2026_12_21 2026_12_24; do
        if new_week_due; then fail "new week due on $TODAY"; fi
    done
    for TODAY in 2026_12_25 2027_01_04; do
        new_week_due || fail "no new week due on $TODAY"
    done
    HAVE_STATE=false TODAY=2026_12_20
    new_week_due || fail "no new week due without a state file"
}

test_next_version_bumps_the_highest_summary_numerically() {
    load_libs
    assert_eq "$(next_version)" v4.18 "after v4.17"
    echo x > "$KGC/release_notes/SUMMARY-v4.9.md"
    echo x > "$KGC/release_notes/SUMMARY-v4.10.md"
    echo x > "$KGC/release_notes/v4.0.md"
    assert_eq "$(next_version)" v4.18 "v4.17 still highest"
    echo x > "$KGC/release_notes/SUMMARY-v4.20.md"
    assert_eq "$(next_version)" v4.21 "after v4.20"
    rm "$KGC"/release_notes/SUMMARY-*.md
    assert_eq "$(next_version)" v4.3 "no summaries"
}

test_state_values_rules() {
    load_libs
    state_values_valid 2026_12_18 v4.18 GEMMA_QUEUED 77 "" 0 || fail "valid GEMMA_QUEUED rejected"
    if state_values_valid 2026_12_18 v4.18 GEMMA_QUEUED "" "" 0; then fail "GEMMA_QUEUED without job"; fi
    if state_values_valid 2026_12_18 v4.18 RDS_LOADED "" "" 0; then fail "RDS_LOADED without S3_VERSION"; fi
    if state_values_valid 2026_02_30 v4.18 STARTED "" "" 0; then fail "impossible RUN_DATE"; fi
    if state_values_valid 2026_12_18 v4.18 STARTED "" 2026-12-18 0; then fail "bad S3_VERSION"; fi
    state_values_valid 2026_12_18 v4.18 PUBLISHED 77 20261218T150000Z 12 || fail "valid PUBLISHED rejected"
}

run_test test_abandon_rule_without_a_listed_job_is_every_state_before_s3_synced
run_test test_abandon_rule_keeps_any_week_whose_job_is_listed
run_test test_abandon_rule_keeps_a_week_whose_extraction_is_finished
run_test test_version_helpers
run_test test_new_week_version_after_each_ending
run_test test_state_write_validates_values_itself
run_test test_abandon_rule_without_a_recorded_job_only_looks_the_week_up
run_test test_abandon_rule_stops_the_run_when_slurm_cannot_answer
run_test test_week_spared_by_the_rule_stays_open
run_test test_state_write_uses_a_temp_file_next_to_the_state_file
run_test test_failed_state_write_leaves_no_temp_file
run_test test_last_friday_is_on_or_before_the_day
run_test test_new_week_is_due_from_the_next_friday
run_test test_next_version_bumps_the_highest_summary_numerically
run_test test_state_values_rules
finish_tests
