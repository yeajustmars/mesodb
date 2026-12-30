#!/usr/bin/env bash
set -euo pipefail

MDB_LOGO=$(cat <<'BT_TEXT'
 __  __             ___  ___
|  \/  |___ ___ ___|   \| _ )
| |\/| / -_|_-</ _ \ |) | _ \
|_|  |_\___/__/\___/___/|___/
BT_TEXT
)
BLUE='\033[0;34m'
NC='\033[0m'
echo -e "${BLUE}${MDB_LOGO}${NC}\n"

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
