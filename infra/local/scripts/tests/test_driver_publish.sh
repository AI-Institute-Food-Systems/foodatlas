#!/usr/bin/env bash
# Driver tests: NOTES_DONE -> S3_SYNCED -> RDS_LOADED -> PUBLISHED, the release
# report's outcomes and the S3 LATEST checks (acceptance 8, 10).
source "$(dirname "${BASH_SOURCE[0]}")/harness.sh"

notes_done_week() {
    seed_outputs NOTES_DONE
    write_state STATE=NOTES_DONE "$@"
}

s3_synced_week() {
    seed_outputs S3_SYNCED
    write_state STATE=S3_SYNCED S3_VERSION=20261218T150000Z "$@"
}

# ---------------------------------------------------------------------------
# NOTES_DONE: report, confirm, sync
# ---------------------------------------------------------------------------
test_unchanged_graph_ends_the_week_without_release() {
    notes_done_week
    FAKE_REPORT_RC=3 run_driver --build-and-publish --no-prompt
    assert_rc 0
    assert_no_file "$KGC/release_notes/SUMMARY-v4.18.md"
    assert_not_called "sync-outputs-to-s3.sh"
    assert_state STATE NO_RELEASE
    assert_state VERSION v4.18
}

test_unchanged_graph_is_published_anyway_with_publish() {
    notes_done_week
    FAKE_REPORT_RC=3 run_driver --publish --no-prompt
    assert_rc 0
    assert_file "$KGC/release_notes/SUMMARY-v4.18.md"
    assert_called "publish-bundle.sh v4.18"
    assert_state STATE PUBLISHED
}

test_failed_report_writes_a_placeholder_changelog() {
    notes_done_week
    FAKE_REPORT_RC=1 run_driver --build-and-publish --no-prompt
    assert_rc 0
    grep -qF "Diff report unavailable" "$KGC/outputs/kg/CHANGELOG.md" || fail "no placeholder CHANGELOG.md"
    assert_called "sync-outputs-to-s3.sh"
    assert_state STATE PUBLISHED
}

test_sync_records_latest_as_s3_version() {
    notes_done_week
    FAKE_SYNC_VERSION=20261218T201500Z run_driver --publish --no-prompt
    assert_rc 0
    assert_called "run-data-load.sh 20261218T201500Z"
    assert_called "--kgc-run 20261218T201500Z"
    assert_state S3_VERSION 20261218T201500Z
}

test_latest_not_matching_the_newest_snapshot_stops() {
    notes_done_week
    mkdir -p "$KGC/data/PreviousFAKG/20991231T000000Z"
    run_driver --build-and-publish --no-prompt
    assert_rc 1
    assert_log "is not the newest data/PreviousFAKG snapshot"
    assert_not_called "run-data-load.sh"
    assert_state STATE NOTES_DONE
    assert_state S3_VERSION ""
}

test_latest_unreadable_after_sync_stops() {
    notes_done_week
    touch "$T/s3/LATEST.fail"
    run_driver --build-and-publish --no-prompt
    assert_rc 1
    assert_called "sync-outputs-to-s3.sh"
    assert_not_called "run-data-load.sh"
    assert_state STATE NOTES_DONE
}

test_failed_sync_keeps_notes_done() {
    notes_done_week FAILURES=1
    FAKE_SYNC_RC=1 run_driver --build-and-publish --no-prompt
    assert_rc 1
    assert_not_called "run-data-load.sh"
    assert_state STATE NOTES_DONE
    assert_state FAILURES 2
}

test_declined_confirmation_changes_nothing() {
    notes_done_week
    DRIVER_INPUT=$'n\n' run_driver --build-and-publish
    assert_rc 0
    assert_log "Publish declined by user"
    assert_called "main.py report"
    assert_not_called "sync-outputs-to-s3.sh"
    assert_state STATE NOTES_DONE
}

# One "y" answers the run's only prompt: a second one would read EOF as "no".
test_confirmed_publish_goes_live() {
    local state="$1"
    seed_outputs "$state"
    write_state "STATE=$state" S3_VERSION="$([[ "$state" == NOTES_DONE ]] || echo 20261218T150000Z)"
    DRIVER_INPUT=$'y\n' run_driver --build-and-publish
    assert_rc 0
    assert_called "publish-bundle.sh v4.18"
    assert_state STATE PUBLISHED
}

test_declined_confirmation_comes_before_the_first_live_step() {
    local state="$1" mode="$2"
    seed_outputs "$state"
    write_state "STATE=$state" S3_VERSION=20261218T150000Z
    snapshot_state
    DRIVER_INPUT=$'n\n' run_driver "$mode"
    assert_rc 0
    assert_log "Publish declined by user"
    assert_not_called "run-data-load.sh"
    assert_not_called "publish-bundle.sh"
    assert_state_unchanged
}

test_unanswered_confirmation_never_publishes() {
    local state="$1"
    seed_outputs "$state"
    write_state "STATE=$state" S3_VERSION="$([[ "$state" == NOTES_DONE ]] || echo 20261218T150000Z)"
    run_driver --build-and-publish
    assert_rc 1
    assert_log "no answer at the prompt"
    assert_not_called "sync-outputs-to-s3.sh"
    assert_not_called "run-data-load.sh"
    assert_not_called "publish-bundle.sh"
    assert_state STATE "$state"
    assert_state FAILURES 1
}

# Old week: "y" before its RDS load. New week: "y" at the IE checkpoint, then
# "n" before its own first production change.
test_confirmation_is_asked_again_for_the_next_week() {
    seed_outputs S3_SYNCED 2026_12_11
    write_state RUN_DATE=2026_12_11 STATE=S3_SYNCED S3_VERSION=20261218T150000Z
    DRIVER_INPUT=$'y\ny\nn\n' run_driver --build-and-publish
    assert_rc 0
    assert_called "run-data-load.sh 20261218T150000Z"
    assert_called "publish-bundle.sh v4.18"
    assert_log "Publish declined by user"
    assert_not_called "sync-outputs-to-s3.sh"
    assert_state RUN_DATE 2026_12_18
    assert_state STATE NOTES_DONE
}

test_declined_confirmation_when_finishing_an_old_week() {
    seed_outputs S3_SYNCED 2026_12_11
    write_state RUN_DATE=2026_12_11 STATE=S3_SYNCED S3_VERSION=20261218T150000Z
    DRIVER_INPUT=$'n\n' run_driver --build-and-publish
    assert_rc 0
    assert_not_called "run-data-load.sh"
    assert_not_called "@backend/ie"
    assert_state RUN_DATE 2026_12_11
    assert_state STATE S3_SYNCED
}

# ---------------------------------------------------------------------------
# S3_SYNCED / RDS_LOADED
# ---------------------------------------------------------------------------
test_s3_synced_loads_rds_without_rebuilding() {
    s3_synced_week
    run_driver --build-and-publish --no-prompt
    assert_rc 0
    assert_called "run-data-load.sh 20261218T150000Z"
    assert_called "publish-bundle.sh v4.18 release_notes/SUMMARY-v4.18.md --kgc-run 20261218T150000Z"
    assert_not_called "uv "
    assert_not_called "gemma_"
    assert_state STATE PUBLISHED
    assert_state S3_VERSION 20261218T150000Z
}

test_changed_latest_alerts_and_stops_before_rds() {
    s3_synced_week
    printf '%s' 20261219T090000Z > "$T/s3/outputs/LATEST"
    run_driver --build-and-publish --no-prompt
    assert_rc 1
    assert_alert "production was changed outside this run"
    assert_not_called "run-data-load.sh"
    assert_not_called "publish-bundle.sh"
    assert_state STATE S3_SYNCED
    assert_state FAILURES 1
}

test_unreadable_latest_stops_without_changed_alert() {
    s3_synced_week
    touch "$T/s3/LATEST.fail"
    run_driver --publish --no-prompt
    assert_rc 1
    assert_no_alert
    assert_log "could not read S3 outputs/LATEST"
    assert_not_called "run-data-load.sh"
    assert_state STATE S3_SYNCED
}

test_failed_rds_load_keeps_s3_synced() {
    s3_synced_week
    FAKE_RDS_RC=1 run_driver --build-and-publish --no-prompt
    assert_rc 1
    assert_not_called "publish-bundle.sh"
    assert_state STATE S3_SYNCED
    assert_state FAILURES 1
}

test_failed_bundle_keeps_rds_loaded() {
    seed_outputs RDS_LOADED
    write_state STATE=RDS_LOADED S3_VERSION=20261218T150000Z
    FAKE_BUNDLE_RC=1 run_driver --build-and-publish --no-prompt
    assert_rc 1
    assert_not_called "run-data-load.sh"
    assert_state STATE RDS_LOADED
    assert_state FAILURES 1
}

run_test test_unchanged_graph_ends_the_week_without_release
run_test test_unchanged_graph_is_published_anyway_with_publish
run_test test_failed_report_writes_a_placeholder_changelog
run_test test_sync_records_latest_as_s3_version
run_test test_latest_not_matching_the_newest_snapshot_stops
run_test test_latest_unreadable_after_sync_stops
run_test test_failed_sync_keeps_notes_done
run_test test_declined_confirmation_changes_nothing
run_test test_confirmed_publish_goes_live NOTES_DONE
run_test test_confirmed_publish_goes_live S3_SYNCED
run_test test_declined_confirmation_comes_before_the_first_live_step S3_SYNCED --build-and-publish
run_test test_declined_confirmation_comes_before_the_first_live_step S3_SYNCED --publish
run_test test_declined_confirmation_comes_before_the_first_live_step RDS_LOADED --build-and-publish
run_test test_declined_confirmation_comes_before_the_first_live_step RDS_LOADED --publish
run_test test_declined_confirmation_when_finishing_an_old_week
run_test test_unanswered_confirmation_never_publishes NOTES_DONE
run_test test_unanswered_confirmation_never_publishes S3_SYNCED
run_test test_unanswered_confirmation_never_publishes RDS_LOADED
run_test test_confirmation_is_asked_again_for_the_next_week
run_test test_s3_synced_loads_rds_without_rebuilding
run_test test_changed_latest_alerts_and_stops_before_rds
run_test test_unreadable_latest_stops_without_changed_alert
run_test test_failed_rds_load_keeps_s3_synced
run_test test_failed_bundle_keeps_rds_loaded
finish_tests
