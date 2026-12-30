#!/usr/bin/env bash
# Fake backend/kgc/scripts/publish-bundle.sh: records the call (run from
# backend/kgc, like the real one needs) and exits $FAKE_BUNDLE_RC (default 0).
set -euo pipefail
echo "publish-bundle.sh $* @${PWD#"$FAKE_REPO"/}" >> "$CALLS"
[[ -f "$2" ]] || { echo "fake bundle: summary file not found: $2" >&2; exit 1; }
exit "${FAKE_BUNDLE_RC:-0}"
