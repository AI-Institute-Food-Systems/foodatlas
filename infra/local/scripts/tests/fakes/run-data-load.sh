#!/usr/bin/env bash
# Fake infra/aws/scripts/run-data-load.sh: records the call and exits
# $FAKE_RDS_RC (default 0).
set -euo pipefail
echo "run-data-load.sh $*" >> "$CALLS"
exit "${FAKE_RDS_RC:-0}"
