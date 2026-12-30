#!/usr/bin/env bash
# Alert hook for run_weekly.sh (set WEEKLY_ALERT_CMD to run this script).
#
# Files the alert as an issue in a private GitHub repo, or comments on the
# alert issue that is already open, so repeated failures of the same outage
# land in one thread instead of opening a new issue every day.
#
# Usage:   alert_github_issue.sh <message>
# Env:     WEEKLY_ALERT_REPO   owner/name of the private alert repo
# Needs:   gh, logged in for the user cron runs as (bash -lc finds its config)

set -euo pipefail

ALERT_LABEL="weekly-alert"
ALERT_TITLE="Weekly pipeline needs attention"

main() {
    local repo="${WEEKLY_ALERT_REPO:?set WEEKLY_ALERT_REPO=owner/name}"
    local message="${1:?usage: alert_github_issue.sh <message>}"
    local open_issue

    open_issue="$(gh issue list --repo "$repo" --state open --label "$ALERT_LABEL" \
        --json number --jq '.[0].number // empty')"
    if [[ -n "$open_issue" ]]; then
        gh issue comment "$open_issue" --repo "$repo" --body "$message"
    else
        gh issue create --repo "$repo" --title "$ALERT_TITLE" --label "$ALERT_LABEL" --body "$message"
    fi
}

main "$@"
