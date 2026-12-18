#!/usr/bin/env bash
set -euo pipefail

# Default to 200 if no argument is provided
CASES="${1:-200}"

if ! [[ "$CASES" =~ ^[1-9][0-9]*$ ]]; then
    echo "Error: Number of cases must be a positive integer." >&2
    echo "Usage: $0 [num_cases] [extra cargo test args...]" >&2
    exit 1
fi

if [ "$#" -gt 0 ]; then
    shift
fi

echo "Running differential_fuzzer with PROPTEST_CASES=${CASES}..."
PROPTEST_CASES="$CASES" cargo test --release -p mesodb-bench --test differential_fuzzer "$@"
