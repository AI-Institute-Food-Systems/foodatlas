#!/usr/bin/env bash
# Driver tests: where each CLI mode starts and stops; --dry-run never writes
# the state file (acceptance 13).
source "$(dirname "${BASH_SOURCE[0]}")/harness.sh"

test_publish_before_notes_done_is_a_usage_error() {
    local state="$1"
    if [[ "$state" != none ]]; then
        seed_outputs KGC_DONE
        write_state "STATE=$state" FAILURES=1
        snapshot_state
    fi
    run_driver --publish --no-prompt
    assert_rc 2
    assert_no_calls
    if [[ "$state" == none ]]; then
        assert_no_file "$WEEKLY_STATE_FILE"
    else
        assert_state_unchanged
    fi
}

test_publish_from_rds_loaded_only_publishes_the_bundle() {
    seed_outputs RDS_LOADED
    write_state STATE=RDS_LOADED S3_VERSION=20261218T150000Z
    run_driver --publish --no-prompt
    assert_rc 0
    assert_called "publish-bundle.sh v4.18 release_notes/SUMMARY-v4.18.md --kgc-run 20261218T150000Z --release-date 2026-12-18"
    assert_not_called "run-data-load.sh"
    assert_not_called "sync-outputs-to-s3.sh"
    assert_not_called "uv "
    assert_state STATE PUBLISHED
}

test_publish_never_rebuilds_a_week_whose_evidence_is_gone() {
    seed_outputs NOTES_DONE
    rm "$IE/outputs/extraction/2026_12_18/extraction_predicted.json"
    write_state STATE=NOTES_DONE
    run_driver --publish --no-prompt
    assert_rc 1
    assert_log "--publish cannot build it"
    assert_not_called "gemma_submit"
    assert_not_called "sync-outputs-to-s3.sh"
    assert_state STATE IE_DONE
}

test_publish_on_a_new_friday_finishes_the_current_week_only() {
    seed_outputs NOTES_DONE 2026_12_11
    write_state RUN_DATE=2026_12_11 STATE=NOTES_DONE
    run_driver --publish --no-prompt
    assert_rc 0
    assert_called "publish-bundle.sh v4.18"
    assert_not_called "gemma_cancel"
    assert_state RUN_DATE 2026_12_11
    assert_state STATE PUBLISHED
}

test_dry_run_previews_without_writing_state() {
    local flags=("$@")
    seed_outputs NOTES_DONE
    write_state STATE=NOTES_DONE FAILURES=1
    snapshot_state
    FAKE_REPORT_RC=3 run_driver "${flags[@]}"
    assert_rc 0
    assert_called "main.py report --fail-if-unchanged"
    assert_called "sync-outputs-to-s3.sh --dry-run"
    assert_called "publish-bundle.sh v4.18 release_notes/SUMMARY-v4.18.md --release-date 2026-12-18 --dry-run"
    assert_not_called "run-data-load.sh"
    assert_file "$KGC/release_notes/SUMMARY-v4.18.md"
    assert_state_unchanged
}

test_failing_dry_run_does_not_touch_state() {
    seed_outputs NOTES_DONE
    write_state STATE=NOTES_DONE FAILURES=1
    snapshot_state
    FAKE_SYNC_RC=1 run_driver --dry-run
    assert_rc 1
    assert_state_unchanged
}

test_dry_run_with_missing_evidence_does_not_touch_state() {
    seed_outputs NOTES_DONE
    rm "$KGC/release_notes/SUMMARY-v4.18.md"
    write_state STATE=NOTES_DONE
    snapshot_state
    run_driver --dry-run
    assert_rc 1
    assert_log "a real run would move back to KGC_DONE"
    assert_not_called "main.py report"
    assert_state_unchanged
}

test_dry_run_outside_notes_done_is_a_usage_error() {
    seed_outputs S3_SYNCED
    write_state STATE=S3_SYNCED S3_VERSION=20261218T150000Z
    snapshot_state
    run_driver --dry-run
    assert_rc 2
    assert_no_calls
    assert_state_unchanged
}

test_no_flag_run_stops_after_notes_done() {
    write_state STATE=STARTED
    run_driver --no-prompt
    assert_rc 0
    assert_state STATE NOTES_DONE
    assert_not_called "main.py report"
    assert_not_called "aws "
}

test_no_flag_run_at_s3_synced_does_nothing() {
    seed_outputs S3_SYNCED
    write_state STATE=S3_SYNCED S3_VERSION=20261218T150000Z
    snapshot_state
    run_driver --no-prompt
    assert_rc 0
    assert_not_called "run-data-load.sh"
    assert_not_called "aws s3"
    assert_state_unchanged
}

# A cron line that lost --no-prompt must fail (and alert), not stop quietly.
test_unanswered_checkpoint_fails_the_run() {
    seed_outputs GEMMA_DONE
    write_state STATE=GEMMA_DONE FAILURES=1
    run_driver
    assert_rc 1
    assert_log "no answer at the prompt"
    assert_not_called "@backend/kgc"
    assert_state STATE GEMMA_DONE
    assert_state FAILURES 2
}

test_declined_checkpoint_stops_cleanly() {
    seed_outputs GEMMA_DONE
    write_state STATE=GEMMA_DONE FAILURES=1
    DRIVER_INPUT=$'n\n' run_driver
    assert_rc 0
    assert_log "Aborted by user after IE"
    assert_not_called "@backend/kgc"
    assert_state FAILURES 1
}

test_ie_only_stops_after_gemma_done() {
    write_state STATE=STARTED
    run_driver --ie-only --no-prompt
    assert_rc 0
    assert_state STATE GEMMA_DONE
    assert_not_called "@backend/kgc"
}

run_test test_publish_before_notes_done_is_a_usage_error none
run_test test_publish_before_notes_done_is_a_usage_error STARTED
run_test test_publish_before_notes_done_is_a_usage_error KGC_DONE
run_test test_publish_before_notes_done_is_a_usage_error PUBLISHED
run_test test_publish_from_rds_loaded_only_publishes_the_bundle
run_test test_publish_never_rebuilds_a_week_whose_evidence_is_gone
run_test test_publish_on_a_new_friday_finishes_the_current_week_only
run_test test_dry_run_previews_without_writing_state --dry-run
run_test test_dry_run_previews_without_writing_state --dry-run --publish
run_test test_failing_dry_run_does_not_touch_state
run_test test_dry_run_with_missing_evidence_does_not_touch_state
run_test test_dry_run_outside_notes_done_is_a_usage_error
run_test test_no_flag_run_stops_after_notes_done
run_test test_no_flag_run_at_s3_synced_does_nothing
run_test test_unanswered_checkpoint_fails_the_run
run_test test_declined_checkpoint_stops_cleanly
run_test test_ie_only_stops_after_gemma_done
finish_tests
