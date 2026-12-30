#!/usr/bin/env bash
# Runs every tests/test_*.sh (driver and Gemma library tests); exits non-zero
# if any of them fails.
set -uo pipefail

tests_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
failed=()
for test_file in "$tests_dir"/test_*.sh; do
    echo "=== ${test_file##*/}"
    bash "$test_file" || failed+=("${test_file##*/}")
done

if [[ ${#failed[@]} -gt 0 ]]; then
    echo "FAILED: ${failed[*]}"
    exit 1
fi
echo "All test files passed."
