#!/usr/bin/env bash
# Fake backend/kgc/scripts/sync-outputs-to-s3.sh: records the call, then does
# what the real one leaves behind — moves the fake outputs/LATEST and snapshots
# outputs/kg/*.parquet into data/PreviousFAKG/<version>/.
#   FAKE_SYNC_VERSION  version to publish (default: now, like the real script)
#   FAKE_SYNC_RC       exit status; non-zero still leaves the upload behind,
#                      like a run that dies after the snapshot
set -euo pipefail
cd "$(dirname "$0")/.."
echo "sync-outputs-to-s3.sh $*" >> "$CALLS"
[[ -f outputs/kg/CHANGELOG.md ]] || { echo "fake sync: no outputs/kg/CHANGELOG.md" >&2; exit 1; }
if [[ "${1:-}" == --dry-run ]]; then
    exit "${FAKE_SYNC_RC:-0}"
fi
version="${FAKE_SYNC_VERSION:-$(date -u +%Y%m%dT%H%M%SZ)}"
mkdir -p "$FAKE_S3/outputs" "data/PreviousFAKG/$version"
printf '%s' "$version" > "$FAKE_S3/outputs/LATEST"
cp outputs/kg/*.parquet "data/PreviousFAKG/$version/"
exit "${FAKE_SYNC_RC:-0}"
