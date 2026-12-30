#!/usr/bin/env bash
# Driver tests: what a new Friday does to the current week — open, abandon or
# finish publishing it — and which VERSION the new week gets (acceptance 11).
source "$(dirname "${BASH_SOURCE[0]}")/harness.sh"

# An unfinished week of 2026_12_11 (release v4.30) stopped at $1 (default
# GEMMA_QUEUED, job 4242), with a half-done extraction and a staging folder.
stopped_old_week() {
    local state="${1:-GEMMA_QUEUED}"
    seed_outputs "$state" 2026_12_11 v4.30
    mkdir -p "$IE/outputs/extraction/2026_12_11" "$IE/outputs/search/_2026_12_11"
    echo chunk > "$IE/outputs/extraction/2026_12_11/chunk_0.tsv"
    echo staged > "$IE/outputs/search/_2026_12_11/marker"
    if [[ "$state" == GEMMA_QUEUED ]]; then
        write_state RUN_DATE=2026_12_11 VERSION=v4.30 STATE=GEMMA_QUEUED GEMMA_JOB=4242
    else
        write_state RUN_DATE=2026_12_11 VERSION=v4.30 "STATE=$state"
    fi
}

assert_old_week_abandoned() {
    assert_no_file "$IE/outputs/search/_2026_12_11"
    assert_eq "$(cat "$IE"/outputs/search/_stale/_2026_12_11.*/marker)" staged "moved staging folder"
    assert_file "$IE/outputs/extraction/2026_12_11/chunk_0.tsv"
    assert_file "$IE/outputs/filtering/2026_12_11/filtered_sentences/information_extraction_input.tsv"
    assert_file "$IE/outputs/search/2026_12_11"
    assert_state RUN_DATE 2026_12_18
    assert_state VERSION v4.30
    assert_state FAILURES 0
}

assert_old_week_not_abandoned() {
    assert_file "$IE/outputs/search/_2026_12_11/marker"
    assert_not_called "@backend/ie"
    if grep -qF "abandoned" "$T/alerts.log" 2>/dev/null; then fail "abandon alert sent"; fi
    assert_state RUN_DATE 2026_12_11
    assert_state VERSION v4.30
}

test_queued_week_whose_job_is_gone_is_abandoned() {
    stopped_old_week
    run_driver --ie-only --no-prompt
    assert_rc 0
    assert_old_week_abandoned
    assert_alert "abandoned week 2026_12_11 at GEMMA_QUEUED"
    # A safety net for a job that appears between the check and the abandon.
    assert_called "gemma_cancel 4242 2026_12_11"
    assert_not_called "gemma_wait 4242"
    assert_state STATE GEMMA_DONE
}

test_week_with_an_unrecorded_job_is_kept_and_attaches() {
    stopped_old_week IE_DONE
    echo "4243 2026_12_11" > "$T/gemma/jobs"
    run_driver --build-and-publish --no-prompt
    assert_rc 0
    assert_not_called "gemma_cancel"
    assert_not_called "gemma_submit"
    assert_called "gemma_wait 4243"
    assert_called "publish-bundle.sh v4.30 release_notes/SUMMARY-v4.30.md"
    assert_old_week_not_abandoned
    assert_state GEMMA_JOB 4243
    assert_state STATE PUBLISHED
}

test_week_before_gemma_without_a_job_is_abandoned() {
    stopped_old_week IE_DONE
    run_driver --ie-only --no-prompt
    assert_rc 0
    assert_called "gemma_find_job 2026_12_11"
    assert_not_called "gemma_cancel"
    assert_old_week_abandoned
    assert_alert "abandoned week 2026_12_11 at IE_DONE"
}

test_queued_week_whose_job_is_listed_is_kept() {
    local listed="$1"
    stopped_old_week
    echo "$listed 2026_12_11" > "$T/gemma/jobs"
    run_driver --build-and-publish --no-prompt
    assert_rc 0
    assert_not_called "gemma_cancel"
    assert_called "gemma_wait $listed"
    assert_called "publish-bundle.sh v4.30 release_notes/SUMMARY-v4.30.md"
    assert_old_week_not_abandoned
    assert_state STATE PUBLISHED
    assert_state GEMMA_JOB "$listed"
    # The next run opens the week that was due.
    run_driver --ie-only --no-prompt
    assert_rc 0
    assert_state RUN_DATE 2026_12_18
    assert_state VERSION v4.31
}

# Needs no GPU: finished first, then the new week opens in the same run.
test_week_with_finished_extraction_is_finished_before_the_new_week() {
    local state="$1" bundle_line ie_line
    stopped_old_week "$state"
    echo '[]' > "$IE/outputs/extraction/2026_12_11/extraction_predicted.json"
    run_driver --build-and-publish --no-prompt
    assert_rc 0
    assert_not_called "gemma_cancel"
    assert_not_called "gemma_submit 2026_12_11"
    if grep -qF "abandoned" "$T/alerts.log" 2>/dev/null; then fail "abandon alert sent"; fi
    assert_called "publish-bundle.sh v4.30 release_notes/SUMMARY-v4.30.md"
    bundle_line="$(grep -nF "publish-bundle.sh v4.30" "$CALLS" | cut -d: -f1)"
    ie_line="$(grep -nF "@backend/ie" "$CALLS" | head -n 1 | cut -d: -f1)"
    (( bundle_line < ie_line )) || fail "new week started before the old one was published"
    assert_state RUN_DATE 2026_12_18
    assert_state VERSION v4.31
    assert_state STATE PUBLISHED
}

test_week_with_finished_extraction_stays_open_without_build_and_publish() {
    stopped_old_week KGC_DONE
    echo '[]' > "$IE/outputs/extraction/2026_12_11/extraction_predicted.json"
    run_driver --no-prompt
    assert_rc 0
    assert_log "stays open at NOTES_DONE"
    assert_state RUN_DATE 2026_12_11
    assert_state STATE NOTES_DONE
}

test_published_version_is_never_handed_out_again() {
    write_state RUN_DATE=2026_12_11 VERSION=v4.30 STATE=PUBLISHED S3_VERSION=20261211T150000Z
    run_driver --ie-only --no-prompt
    assert_rc 0
    assert_state RUN_DATE 2026_12_18
    assert_state VERSION v4.31
}

test_slurm_error_never_abandons() {
    local fn="$1" state="$2"
    stopped_old_week "$state"
    if [[ "$state" == IE_DONE ]]; then echo "4243 2026_12_11" > "$T/gemma/jobs"; fi
    echo 2 > "$T/gemma/$fn.rc"
    run_driver --build-and-publish --no-prompt
    assert_rc 1
    assert_old_week_not_abandoned
    assert_no_alert
    assert_state STATE "$state"
    assert_state FAILURES 1
}

test_uploaded_week_is_published_before_the_new_week() {
    local state="$1"
    seed_outputs "$state" 2026_12_11
    write_state RUN_DATE=2026_12_11 "STATE=$state" S3_VERSION=20261218T150000Z
    run_driver --build-and-publish --no-prompt
    assert_rc 0
    if [[ "$state" == S3_SYNCED ]]; then
        assert_called "run-data-load.sh 20261218T150000Z"
    else
        assert_not_called "run-data-load.sh 20261218T150000Z"
    fi
    assert_called "publish-bundle.sh v4.18 release_notes/SUMMARY-v4.18.md --kgc-run 20261218T150000Z --release-date 2026-12-11"
    assert_not_called "gemma_cancel"
    assert_state RUN_DATE 2026_12_18
    assert_state VERSION v4.19
    assert_state STATE PUBLISHED
}

test_changed_latest_stops_finishing_the_old_week() {
    seed_outputs S3_SYNCED 2026_12_11
    write_state RUN_DATE=2026_12_11 STATE=S3_SYNCED S3_VERSION=20261218T150000Z
    printf '%s' 20261219T090000Z > "$T/s3/outputs/LATEST"
    run_driver --build-and-publish --no-prompt
    assert_rc 1
    assert_alert "production was changed outside this run"
    assert_not_called "run-data-load.sh"
    assert_not_called "publish-bundle.sh"
    assert_not_called "@backend/ie"
    assert_state RUN_DATE 2026_12_11
    assert_state STATE S3_SYNCED
}

test_uploaded_week_blocks_a_new_week_without_build_and_publish() {
    local state="$1" mode=("${@:2}")
    seed_outputs "$state" 2026_12_11
    write_state RUN_DATE=2026_12_11 "STATE=$state" S3_VERSION=20261218T150000Z
    run_driver "${mode[@]}" --no-prompt
    assert_rc 1
    assert_log "Finish it first: run_weekly.sh --publish"
    assert_not_called "run-data-load.sh"
    assert_not_called "publish-bundle.sh"
    assert_not_called "uv "
    assert_state RUN_DATE 2026_12_11
    assert_state STATE "$state"
    assert_state FAILURES 1
}

test_published_week_is_followed_by_the_next_version() {
    echo "# Summary v4.18" > "$KGC/release_notes/SUMMARY-v4.18.md"
    write_state RUN_DATE=2026_12_11 STATE=PUBLISHED S3_VERSION=20261211T150000Z
    run_driver --ie-only --no-prompt
    assert_rc 0
    assert_state RUN_DATE 2026_12_18
    assert_state VERSION v4.19
    assert_state S3_VERSION ""
    assert_state STATE GEMMA_DONE
}

test_week_without_release_keeps_its_version() {
    echo "# Summary v4.18" > "$KGC/release_notes/SUMMARY-v4.18.md"
    write_state RUN_DATE=2026_12_11 VERSION=v4.18 STATE=NO_RELEASE FAILURES=3
    run_driver --ie-only --no-prompt
    assert_rc 0
    assert_state RUN_DATE 2026_12_18
    assert_state VERSION v4.18
    assert_state FAILURES 0
}

test_first_run_after_friday_opens_the_week_dated_today() {
    write_state RUN_DATE=2026_12_11 STATE=PUBLISHED
    WEEKLY_TODAY=2026_12_21 run_driver --ie-only --no-prompt
    assert_rc 0
    assert_state RUN_DATE 2026_12_21
    assert_called "uv run python main.py run --stages 1:3 @backend/ie"
}

test_date_and_version_apply_to_a_week_this_run_opens() {
    WEEKLY_TODAY=2026_12_20 run_driver --ie-only --no-prompt --date 2026_12_19 --version v5.0
    assert_rc 0
    assert_state RUN_DATE 2026_12_19
    assert_state VERSION v5.0
    assert_file "$SCRIPTS/logs/weekly/2026_12_19/pipeline.log"
}

run_test test_queued_week_whose_job_is_gone_is_abandoned
run_test test_week_with_an_unrecorded_job_is_kept_and_attaches
run_test test_week_before_gemma_without_a_job_is_abandoned
run_test test_queued_week_whose_job_is_listed_is_kept 4242
run_test test_queued_week_whose_job_is_listed_is_kept 4343
run_test test_week_with_finished_extraction_is_finished_before_the_new_week GEMMA_QUEUED
run_test test_week_with_finished_extraction_is_finished_before_the_new_week GEMMA_DONE
run_test test_week_with_finished_extraction_is_finished_before_the_new_week KGC_DONE
run_test test_week_with_finished_extraction_is_finished_before_the_new_week NOTES_DONE
run_test test_week_with_finished_extraction_stays_open_without_build_and_publish
run_test test_published_version_is_never_handed_out_again
run_test test_slurm_error_never_abandons gemma_job_active GEMMA_QUEUED
run_test test_slurm_error_never_abandons gemma_find_job GEMMA_QUEUED
run_test test_slurm_error_never_abandons gemma_find_job IE_DONE
run_test test_slurm_error_never_abandons gemma_cancel GEMMA_QUEUED
run_test test_uploaded_week_is_published_before_the_new_week S3_SYNCED
run_test test_uploaded_week_is_published_before_the_new_week RDS_LOADED
run_test test_changed_latest_stops_finishing_the_old_week
run_test test_uploaded_week_blocks_a_new_week_without_build_and_publish RDS_LOADED
run_test test_uploaded_week_blocks_a_new_week_without_build_and_publish S3_SYNCED --ie-only
run_test test_published_week_is_followed_by_the_next_version
run_test test_week_without_release_keeps_its_version
run_test test_first_run_after_friday_opens_the_week_dated_today
run_test test_date_and_version_apply_to_a_week_this_run_opens
finish_tests
