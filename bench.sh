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

usage() {
  cat <<EOF
Usage:
  $0 --save <name>       Run benchmarks and save results as <name>
  $0 --baseline <name>   Run benchmarks and compare against existing <name>
  $0 --last-run-only     Run benchmarks without saving or comparing a baseline
  $0 --list              List all saved baselines

Options:
  -s, --save <name>      Save a new (or overwrite an existing) baseline
  -b, --baseline <name>  Compare against an existing baseline (alias: --compare)
  -l, --list             List existing saved baselines
  -h, --help             Show this help message
EOF
}

get_baselines() {
  local target_dir="${CARGO_TARGET_DIR:-target}"
  local criterion_dir="$target_dir/criterion"

  [[ -d "$criterion_dir" ]] || return 0

  find "$criterion_dir" -name 'estimates.json' -print0 \
    | while IFS= read -r -d '' file; do
        basename "$(dirname "$file")"
      done \
    | grep -vxE 'base|new|change' \
    | sort -u || true
}

list_baselines() {
  local target_dir="${CARGO_TARGET_DIR:-target}"
  local criterion_dir="$target_dir/criterion"

  if [[ ! -d "$criterion_dir" ]]; then
    echo "No saved baselines found."
    return 0
  fi

  local counts
  counts=$(
    find "$criterion_dir" -name 'estimates.json' -print0 \
      | while IFS= read -r -d '' file; do
          basename "$(dirname "$file")"
        done \
      | grep -vxE 'base|new|change' \
      | sort \
      | uniq -c || true
  )

  if [[ -z "$counts" ]]; then
    echo "No saved baselines found."
    return 0
  fi

  while read -r count name; do
    if [[ "$count" -eq 1 ]]; then
      echo "$name (1 benchmark)"
    else
      echo "$name ($count benchmarks)"
    fi
  done <<< "$counts"
}

if [[ $# -eq 0 ]]; then
  usage >&2
  exit 1
fi

case "$1" in
  -h|--help)
    usage
    exit 0
    ;;
  -l|--list)
    if [[ $# -ne 1 ]]; then
      echo "Error: --list does not accept additional arguments" >&2
      usage >&2
      exit 1
    fi
    list_baselines
    ;;
  --last-run-only)
    if [[ $# -ne 1 ]]; then
      echo "Error: --last-run-only does not accept additional arguments" >&2
      usage >&2
      exit 1
    fi
    exec cargo bench -p mesodb-bench --bench '*'
    ;;
  -s|--save)
    if [[ $# -ne 2 || "$2" == -* ]]; then
      echo "Error: --save requires a baseline name" >&2
      usage >&2
      exit 1
    fi
    exec cargo bench -p mesodb-bench --bench '*' -- --save-baseline "$2"
    ;;
  -b|--baseline|--compare)
    if [[ $# -ne 2 || "$2" == -* ]]; then
      echo "Error: --baseline requires an existing baseline name" >&2
      usage >&2
      exit 1
    fi
    baselines=$(get_baselines)
    if [[ -z "$baselines" ]] || ! grep -qxF -- "$2" <<< "$baselines"; then
      echo "Error: Baseline '$2' not found." >&2
      if [[ -n "$baselines" ]]; then
        echo "Available baselines:" >&2
        sed 's/^/  /' <<< "$baselines" >&2
      else
        echo "No saved baselines exist yet. Create one first with: $0 --save $2" >&2
      fi
      exit 1
    fi
    exec cargo bench -p mesodb-bench --bench '*' -- --baseline-lenient "$2"
    ;;
  *)
    echo "Error: Unknown option '$1'" >&2
    usage >&2
    exit 1
    ;;
esac
