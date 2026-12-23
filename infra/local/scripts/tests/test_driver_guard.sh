#!/usr/bin/env bash
# Driver tests: the unrecorded-sync guard — a run that died after the S3 sync
# snapshotted the build but before S3_SYNCED was written (acceptance 9).
source "$(dirname "${BASH_SOURCE[0]}")/harness.sh"

SNAPSHOT=""

utc_hours_ago() {
    date -u -d "$1 hours ago" +%Y%m%dT%H%M%SZ
}

# A NOTES_DONE week whose summary was written 2 h ago and whose build was
# synced as snapshot $1 (default 1 h ago) with identical parquet files.
synced_but_unrecorded() {
    SNAPSHOT="${1:-$(utc_hours_ago 1)}"
    seed_outputs NOTES_DONE
    touch -d "2 hours ago" "$KGC/release_notes/SUMMARY-v4.18.md"
    mkdir -p "$KGC/data/PreviousFAKG/$SNAPSHOT"
    cp "$KGC/outputs/kg"/*.parquet "$KGC/data/PreviousFAKG/$SNAPSHOT/"
    printf '%s' "$SNAPSHOT" > "$T/s3/outputs/LATEST"
    write_state STATE=NOTES_DONE FAILURES=1
}

# Run with FAKE_SYNC_VERSION=20991231T000000Z --publish: a fresh sync, not the snapshot.
assert_report_ran_normally() {
    assert_rc 0
    assert_called "main.py report --fail-if-unchanged"
    assert_called "sync-outputs-to-s3.sh"
    assert_called "run-data-load.sh 20991231T000000Z"
    assert_state STATE PUBLISHED
    assert_state S3_VERSION 20991231T000000Z
}

test_newer_identical_snapshot_records_s3_synced() {
    synced_but_unrecorded
    FAKE_SYNC_VERSION=20991231T000000Z run_driver --no-prompt
    assert_rc 0
    assert_not_called "main.py report"
    assert_not_called "sync-outputs-to-s3.sh"
    assert_state STATE S3_SYNCED
    assert_state S3_VERSION "$SNAPSHOT"
    assert_state FAILURES 0
}

test_guarded_week_publishes_the_snapshot() {
    synced_but_unrecorded
    run_driver --build-and-publish --no-prompt
    assert_rc 0
    assert_not_called "main.py report"
    assert_called "run-data-load.sh $SNAPSHOT"
    assert_called "--kgc-run $SNAPSHOT"
    assert_state STATE PUBLISHED
}

test_older_snapshot_runs_the_report() {
    synced_but_unrecorded "$(utc_hours_ago 3)"
    FAKE_SYNC_VERSION=20991231T000000Z run_driver --publish --no-prompt
    assert_report_ran_normally
}

# alter_snapshot different|partial|truncated|extra — the snapshot no longer
# matches the build.
alter_snapshot() {
    local snapshot_dir="$KGC/data/PreviousFAKG/$SNAPSHOT"
    case "$1" in
        different) echo "changed" > "$snapshot_dir/triplets.parquet" ;;
        partial)   rm "$snapshot_dir/triplets.parquet" ;;
        truncated) head -c 5 "$KGC/outputs/kg/triplets.parquet" > "$snapshot_dir/triplets.parquet" ;;
        extra)     echo "extra" > "$snapshot_dir/bioassays.parquet" ;;
    esac
}

# outputs/kg changed after the upload: completing would snapshot a build S3
# never got, so the report runs and the snapshot is left as it was.
test_changed_snapshot_named_by_latest_is_not_completed() {
    synced_but_unrecorded
    alter_snapshot "$1"
    cp -r "$KGC/data/PreviousFAKG/$SNAPSHOT" "$T/snapshot.before"
    FAKE_SYNC_VERSION=20991231T000000Z run_driver --publish --no-prompt
    assert_report_ran_normally
    diff -r "$T/snapshot.before" "$KGC/data/PreviousFAKG/$SNAPSHOT" >/dev/null || fail "snapshot was changed"
}

test_mismatched_snapshot_not_named_by_latest_runs_the_report() {
    synced_but_unrecorded
    alter_snapshot "$1"
    printf '%s' "$BASELINE_SNAPSHOT" > "$T/s3/outputs/LATEST"
    FAKE_SYNC_VERSION=20991231T000000Z run_driver --publish --no-prompt
    assert_report_ran_normally
}

test_incomplete_snapshot_named_by_latest_is_completed() {
    synced_but_unrecorded
    alter_snapshot "$1"
    run_driver --no-prompt
    assert_rc 0
    assert_not_called "main.py report"
    assert_not_called "sync-outputs-to-s3.sh"
    cmp -s "$KGC/outputs/kg/triplets.parquet" "$KGC/data/PreviousFAKG/$SNAPSHOT/triplets.parquet" \
        || fail "snapshot not completed"
    assert_state STATE S3_SYNCED
    assert_state S3_VERSION "$SNAPSHOT"
}

test_incomplete_snapshot_with_unreadable_latest_stops() {
    synced_but_unrecorded
    alter_snapshot partial
    touch "$T/s3/LATEST.fail"
    run_driver --build-and-publish --no-prompt
    assert_rc 1
    assert_not_called "main.py report"
    assert_no_file "$KGC/data/PreviousFAKG/$SNAPSHOT/triplets.parquet"
    assert_state STATE NOTES_DONE
    assert_state FAILURES 2
}

test_incomplete_snapshot_in_dry_run_is_left_alone() {
    synced_but_unrecorded
    alter_snapshot partial
    snapshot_state
    run_driver --dry-run
    assert_rc 0
    assert_log "already uploaded as $SNAPSHOT"
    assert_no_file "$KGC/data/PreviousFAKG/$SNAPSHOT/triplets.parquet"
    assert_state_unchanged
}

test_two_empty_parquet_sets_are_not_a_match() {
    synced_but_unrecorded
    rm "$KGC/outputs/kg"/*.parquet "$KGC/data/PreviousFAKG/$SNAPSHOT"/*.parquet
    run_driver --no-prompt
    assert_rc 0
    assert_state STATE NOTES_DONE
    assert_state S3_VERSION ""
}

test_guard_runs_before_evidence() {
    synced_but_unrecorded
    rm "$IE/outputs/extraction/2026_12_18/extraction_predicted.json"
    run_driver --no-prompt
    assert_rc 0
    assert_state STATE S3_SYNCED
    assert_state S3_VERSION "$SNAPSHOT"
    assert_not_called "gemma_"
}

test_newer_symlinked_snapshot_is_ignored() {
    synced_but_unrecorded "$(utc_hours_ago 3)"
    ln -s "$KGC/data/PreviousFAKG/$SNAPSHOT" "$KGC/data/PreviousFAKG/$(utc_hours_ago 1)"
    FAKE_SYNC_VERSION=20991231T000000Z run_driver --publish --no-prompt
    assert_report_ran_normally
}

test_rerun_after_dying_past_the_snapshot_is_not_a_no_release() {
    seed_outputs NOTES_DONE
    touch -d "1 hour ago" "$KGC/release_notes/SUMMARY-v4.18.md"
    write_state STATE=NOTES_DONE
    FAKE_SYNC_RC=1 run_driver --build-and-publish --no-prompt
    assert_rc 1
    assert_state STATE NOTES_DONE
    local synced
    synced="$(cat "$T/s3/outputs/LATEST")"
    # The rerun's report would diff the build against its own snapshot.
    FAKE_REPORT_RC=3 run_driver --build-and-publish --no-prompt
    assert_rc 0
    assert_calls "main.py report" 1
    assert_called "run-data-load.sh $synced"
    assert_state STATE PUBLISHED
    assert_state S3_VERSION "$synced"
}

test_guard_runs_before_the_week_decision() {
    synced_but_unrecorded
    WEEKLY_TODAY=2026_12_25 run_driver --build-and-publish --no-prompt
    assert_rc 0
    assert_called "run-data-load.sh $SNAPSHOT"
    assert_called "publish-bundle.sh v4.18 release_notes/SUMMARY-v4.18.md --kgc-run $SNAPSHOT"
    assert_not_called "gemma_cancel"
    assert_no_alert
    # The old week is published before the new week builds anything.
    local bundle_line report_line
    bundle_line="$(grep -nF "publish-bundle.sh v4.18" "$CALLS" | cut -d: -f1)"
    report_line="$(grep -nF "main.py report" "$CALLS" | head -n 1 | cut -d: -f1)"
    (( bundle_line < report_line )) || fail "new week's report ran before the old week was published"
    assert_state RUN_DATE 2026_12_25
    assert_state VERSION v4.19
    assert_state STATE PUBLISHED
}

test_guard_in_dry_run_writes_nothing() {
    synced_but_unrecorded
    snapshot_state
    run_driver --dry-run
    assert_rc 0
    assert_log "already uploaded as $SNAPSHOT"
    assert_not_called "main.py report"
    assert_state_unchanged
}

run_test test_newer_identical_snapshot_records_s3_synced
run_test test_guarded_week_publishes_the_snapshot
run_test test_older_snapshot_runs_the_report
run_test test_mismatched_snapshot_not_named_by_latest_runs_the_report different
run_test test_mismatched_snapshot_not_named_by_latest_runs_the_report partial
run_test test_mismatched_snapshot_not_named_by_latest_runs_the_report extra
run_test test_incomplete_snapshot_named_by_latest_is_completed partial
run_test test_incomplete_snapshot_named_by_latest_is_completed truncated
run_test test_changed_snapshot_named_by_latest_is_not_completed different
run_test test_changed_snapshot_named_by_latest_is_not_completed extra
run_test test_incomplete_snapshot_with_unreadable_latest_stops
run_test test_incomplete_snapshot_in_dry_run_is_left_alone
run_test test_two_empty_parquet_sets_are_not_a_match
run_test test_guard_runs_before_evidence
run_test test_newer_symlinked_snapshot_is_ignored
run_test test_rerun_after_dying_past_the_snapshot_is_not_a_no_release
run_test test_guard_runs_before_the_week_decision
run_test test_guard_in_dry_run_writes_nothing
finish_tests
