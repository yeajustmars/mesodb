#!/usr/bin/env bash
set -euo pipefail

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

list_baselines() {
  local target_dir="${CARGO_TARGET_DIR:-target}"
  local criterion_dir="$target_dir/criterion"

  if [[ ! -d "$criterion_dir" ]]; then
    echo "No baselines found ($criterion_dir does not exist)."
    return 0
  fi

  local baselines
  baselines=$(
    find "$criterion_dir" -name 'estimates.json' -print0 \
      | while IFS= read -r -d '' file; do
          basename "$(dirname "$file")"
        done \
      | grep -vxE 'base|new|change' \
      | sort -u || true
  )

  if [[ -z "$baselines" ]]; then
    echo "No saved baselines found."
  else
    echo "$baselines"
  fi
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
    exec cargo bench -p mesodb-bench --bench '*' -- --baseline "$2"
    ;;
  *)
    echo "Error: Unknown option '$1'" >&2
    usage >&2
    exit 1
    ;;
esac
