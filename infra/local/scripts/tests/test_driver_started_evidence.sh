#!/usr/bin/env bash
# Driver tests: the STARTED step's folder handling, and moving back when a
# finished step's evidence is gone (acceptance 7, 14).
source "$(dirname "${BASH_SOURCE[0]}")/harness.sh"

# ---------------------------------------------------------------------------
# STARTED
# ---------------------------------------------------------------------------
test_finalized_search_folder_runs_stages_2_to_3() {
    mkdir -p "$IE/outputs/search/2026_12_18"
    write_state STATE=STARTED
    run_driver --ie-only --no-prompt
    assert_rc 0
    assert_called "uv run python main.py run --stages 2:3 @backend/ie"
    assert_not_called "--stages 1:3"
    assert_state STATE GEMMA_DONE
}

test_staging_folder_of_another_date_is_moved_aside() {
    mkdir -p "$IE/outputs/search/_2026_12_11" "$IE/outputs/search/_2026_12_18"
    echo old > "$IE/outputs/search/_2026_12_11/marker"
    echo own > "$IE/outputs/search/_2026_12_18/marker"
    write_state STATE=STARTED
    run_driver --ie-only --no-prompt
    assert_rc 0
    assert_no_file "$IE/outputs/search/_2026_12_11"
    assert_eq "$(cat "$IE"/outputs/search/_stale/_2026_12_11.*/marker)" old "moved staging folder"
    # This week's own staging folder is resumed and promoted by the search.
    assert_eq "$(cat "$IE/outputs/search/2026_12_18/marker")" own "own staging folder"
    assert_called "--stages 1:3"
}

test_unfinished_chunks_of_an_older_input_are_moved_aside() {
    local week="$IE/outputs/extraction/2026_12_18"
    mkdir -p "$week"
    echo chunk > "$week/chunk_0.tsv"
    write_state STATE=STARTED
    run_driver --ie-only --no-prompt
    assert_rc 0
    assert_eq "$(cat "$IE"/outputs/extraction/_stale/2026_12_18.*/chunk_0.tsv)" chunk "moved chunk"
    assert_no_file "$week/chunk_0.tsv"
    assert_file "$week/extraction_predicted.json"
    assert_state STATE GEMMA_DONE
}

test_unfinished_chunks_of_a_running_job_are_left_for_a_human() {
    local week="$IE/outputs/extraction/2026_12_18"
    mkdir -p "$week"
    echo chunk > "$week/chunk_0.tsv"
    echo "4545 2026_12_18" > "$T/gemma/jobs"
    write_state STATE=STARTED
    run_driver --ie-only --no-prompt
    assert_rc 1
    assert_alert "Gemma job 4545 is running for week 2026_12_18"
    assert_file "$week/chunk_0.tsv"
    assert_no_file "$IE/outputs/extraction/_stale"
    assert_not_called "@backend/ie"
    assert_state STATE STARTED
}

test_unfinished_chunks_when_slurm_cannot_answer_are_kept() {
    local week="$IE/outputs/extraction/2026_12_18"
    mkdir -p "$week"
    echo chunk > "$week/chunk_0.tsv"
    echo 2 > "$T/gemma/gemma_find_job.rc"
    write_state STATE=STARTED
    run_driver --ie-only --no-prompt
    assert_rc 1
    assert_file "$week/chunk_0.tsv"
    assert_not_called "@backend/ie"
    assert_state FAILURES 1
}

test_finished_extraction_is_never_rebuilt() {
    mkdir -p "$IE/outputs/extraction/2026_12_18"
    echo '[]' > "$IE/outputs/extraction/2026_12_18/extraction_predicted.json"
    write_state STATE=STARTED
    run_driver --build-and-publish --no-prompt
    assert_rc 1
    assert_alert "refusing to rebuild its input"
    assert_not_called "@backend/ie"
    assert_state STATE STARTED
    assert_state FAILURES 1
}

test_ie_failure_keeps_started() {
    write_state STATE=STARTED
    FAKE_UV_FAIL="--stages 1:3" run_driver --ie-only --no-prompt
    assert_rc 1
    assert_state STATE STARTED
    assert_state FAILURES 1
    assert_not_called "gemma_"
}

# ---------------------------------------------------------------------------
# Evidence
# ---------------------------------------------------------------------------
test_missing_extraction_json_moves_back_and_reruns() {
    local state="$1"
    seed_outputs "$state"
    rm "$IE/outputs/extraction/2026_12_18/extraction_predicted.json"
    write_state "STATE=$state" FAILURES=1
    run_driver --no-prompt
    assert_rc 0
    assert_log "moving back to IE_DONE"
    assert_called "gemma_submit 2026_12_18"
    assert_called "uv run python main.py run @backend/kgc"
    assert_called "render_summary.py --version v4.18"
    assert_state STATE NOTES_DONE
    assert_state FAILURES 0
}

test_missing_filtered_input_moves_back_to_started() {
    seed_outputs IE_DONE
    rm "$IE/outputs/filtering/2026_12_18/filtered_sentences/information_extraction_input.tsv"
    write_state STATE=IE_DONE
    run_driver --ie-only --no-prompt
    assert_rc 0
    assert_log "moving back to STARTED"
    assert_called "uv run python main.py run --stages 2:3 @backend/ie"
    assert_state STATE GEMMA_DONE
}

test_missing_summary_moves_back_to_kgc_done() {
    seed_outputs NOTES_DONE
    rm "$KGC/release_notes/SUMMARY-v4.18.md"
    write_state STATE=NOTES_DONE
    run_driver --build-and-publish --no-prompt
    assert_rc 0
    assert_log "moving back to KGC_DONE"
    assert_not_called "uv run python main.py run @backend/kgc"
    assert_called "render_summary.py --version v4.18"
    assert_state STATE PUBLISHED
}

test_moving_back_does_not_count_as_a_failure() {
    seed_outputs KGC_DONE
    rm "$IE/outputs/extraction/2026_12_18/extraction_predicted.json"
    write_state STATE=KGC_DONE FAILURES=1
    echo 1 > "$T/gemma/gemma_submit.rc"
    run_driver --no-prompt
    assert_rc 1
    assert_state STATE IE_DONE
    assert_state FAILURES 2
}

test_gemma_queued_is_exempt_from_evidence() {
    seed_outputs GEMMA_QUEUED
    rm "$IE/outputs/filtering/2026_12_18/filtered_sentences/information_extraction_input.tsv"
    echo "4242 2026_12_18" > "$T/gemma/jobs"
    write_state STATE=GEMMA_QUEUED GEMMA_JOB=4242
    run_driver --ie-only --no-prompt
    assert_rc 0
    assert_called "gemma_wait 4242"
    assert_not_called "@backend/ie"
    assert_state STATE GEMMA_DONE
}

run_test test_finalized_search_folder_runs_stages_2_to_3
run_test test_staging_folder_of_another_date_is_moved_aside
run_test test_unfinished_chunks_of_an_older_input_are_moved_aside
run_test test_unfinished_chunks_of_a_running_job_are_left_for_a_human
run_test test_unfinished_chunks_when_slurm_cannot_answer_are_kept
run_test test_finished_extraction_is_never_rebuilt
run_test test_ie_failure_keeps_started
run_test test_missing_extraction_json_moves_back_and_reruns GEMMA_DONE
run_test test_missing_extraction_json_moves_back_and_reruns KGC_DONE
run_test test_missing_extraction_json_moves_back_and_reruns NOTES_DONE
run_test test_missing_filtered_input_moves_back_to_started
run_test test_missing_summary_moves_back_to_kgc_done
run_test test_moving_back_does_not_count_as_a_failure
run_test test_gemma_queued_is_exempt_from_evidence
finish_tests
