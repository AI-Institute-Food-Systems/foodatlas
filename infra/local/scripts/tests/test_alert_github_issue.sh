#!/usr/bin/env bash
# Tests for alert_github_issue.sh with a stub `gh` (no network, no real repo).
set -uo pipefail

SCRIPT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/alert_github_issue.sh"
PASSED=0
FAILED=0

# A stub gh that records its arguments and answers `issue list` with $STUB_OPEN.
setup() {
    CASE="$(mktemp -d)"
    mkdir -p "$CASE/bin"
    cat > "$CASE/bin/gh" <<'STUB'
#!/usr/bin/env bash
printf '%s\n' "$*" >> "$STUB_CALLS"
[[ "$1 $2" == "issue list" ]] && printf '%s' "${STUB_OPEN:-}"
exit 0
STUB
    chmod +x "$CASE/bin/gh"
    export STUB_CALLS="$CASE/calls" PATH="$CASE/bin:$PATH" WEEKLY_ALERT_REPO="me/alerts"
    : > "$STUB_CALLS"
}

check() {
    local name="$1"; shift
    if "$@"; then echo "ok   - $name"; PASSED=$((PASSED + 1))
    else echo "FAIL - $name"; FAILED=$((FAILED + 1)); fi
    rm -rf "$CASE"
}

test_creates_an_issue_when_none_is_open() {
    STUB_OPEN="" bash "$SCRIPT" "week 2026_12_25 failed twice" || return 1
    grep -q '^issue create --repo me/alerts --title Weekly pipeline needs attention --label weekly-alert --body week 2026_12_25 failed twice$' "$STUB_CALLS"
}

test_comments_on_the_open_issue() {
    STUB_OPEN="7" bash "$SCRIPT" "still failing" || return 1
    grep -q '^issue comment 7 --repo me/alerts --body still failing$' "$STUB_CALLS" \
        && ! grep -q '^issue create' "$STUB_CALLS"
}

test_refuses_without_a_repo() {
    ! WEEKLY_ALERT_REPO="" bash "$SCRIPT" "msg" 2>/dev/null && [[ ! -s "$STUB_CALLS" ]]
}

for t in test_creates_an_issue_when_none_is_open test_comments_on_the_open_issue test_refuses_without_a_repo; do
    setup
    check "$t" "$t"
done
echo "test_alert_github_issue.sh: $PASSED passed, $FAILED failed"
[[ "$FAILED" -eq 0 ]]
