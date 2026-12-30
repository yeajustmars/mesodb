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

# ==============================================================================
# MesoDB Workspace Verification & Release-Gate Runner
# ==============================================================================

SCRIPT_NAME="$(basename "$0")"
REPO_ROOT="$(git rev-parse --show-toplevel 2>/dev/null || (cd "$(dirname "${BASH_SOURCE[0]}")" && pwd))"

# Defaults
DO_FMT=0
DO_CLIPPY=0
DO_TEST=0
DO_SERVER=0
DO_HTTP=0
DO_FLIGHT=0
DO_FUZZ=0
DO_RELEASE=0
DO_BENCH=0
ANY_SELECTED=0

PACKAGE=""
FUZZ_CASES="${PROPTEST_CASES:-200}"
BENCH_FILTER=""
NOCAPTURE=0
KEEP_GOING=0
DRY_RUN=0
USE_COLOR=1

if [[ ! -t 1 || -n "${NO_COLOR:-}" ]]; then
    USE_COLOR=0
fi

# Result tracking (indexed arrays for Bash 3.2+ / macOS compatibility)
STEP_LABELS=()
STEP_STATUSES=()
STEP_DURATIONS=()

# ------------------------------------------------------------------------------
# Styling & Output Helpers
# ------------------------------------------------------------------------------
init_colors() {
    if [[ "$USE_COLOR" -eq 1 ]]; then
        C_RESET=$'\033[0m'
        C_BOLD=$'\033[1m'
        C_DIM=$'\033[2m'
        C_RED=$'\033[31m'
        C_GREEN=$'\033[32m'
        C_YELLOW=$'\033[33m'
        C_BLUE=$'\033[34m'
        C_MAGENTA=$'\033[35m'
        C_CYAN=$'\033[36m'
    else
        C_RESET=""
        C_BOLD=""
        C_DIM=""
        C_RED=""
        C_GREEN=""
        C_YELLOW=""
        C_BLUE=""
        C_MAGENTA=""
        C_CYAN=""
    fi
}

format_duration() {
    local total="$1"
    if (( total >= 60 )); then
        printf "%dm %02ds" $((total / 60)) $((total % 60))
    else
        printf "%ds" "$total"
    fi
}

print_help() {
    init_colors
    cat <<EOF
${C_BOLD}${C_MAGENTA}MesoDB Test & Release-Gate Runner${C_RESET}

${C_BOLD}USAGE:${C_RESET}
  ./${SCRIPT_NAME} [PRESET | STEPS...] [OPTIONS]

  Running with no step flags defaults to ${C_CYAN}--quick${C_RESET} (fmt + clippy + workspace tests).
  Flags are composable and always execute in canonical order (fast checks first).

${C_BOLD}PRESETS:${C_RESET}
  --quick                Run fmt, clippy, and workspace tests (default)
  --gate                 Run Phase 6D release gate: clippy, test, fuzz, release build
  --all                  Run everything: fmt, clippy, test, fuzz, release build, bench

${C_BOLD}INDIVIDUAL STEPS:${C_RESET}
  --fmt                  Check Rust formatting (cargo fmt --all -- --check)
  --clippy               Run Clippy with -D warnings across all targets
  --test                 Run full workspace test suite (cargo test --workspace)
  --server               Run all mesodb-server unit & integration tests
  --http                 Run mesodb-server HTTP v1 integration tests
  --flight               Run mesodb-server Arrow Flight v1 integration tests
  --fuzz                 Run release differential fuzzer (mesodb-bench)
  --release              Build --release binaries and report binary sizes
  --bench                Run Criterion benchmarks (mesodb-bench)

${C_BOLD}OPTIONS:${C_RESET}
  -p, --package <CRATE>  Scope --clippy and --test to a single workspace crate
                         (mesodb-core, mesodb-server, mesodb-cli, mesodb-bench,
                          mesodb-doc, mesodb-edn-macros, mesodb-edn-macros-impl)
  --fuzz-cases <N>       Set PROPTEST_CASES for --fuzz (default: ${FUZZ_CASES})
  --bench-filter <NAME>  Run a specific benchmark target (e.g., flight)
  --nocapture            Pass -- --nocapture to cargo test invocations
  -k, --keep-going       Continue running remaining steps after a failure
  --dry-run              Print the commands that would run without executing them
  --no-color             Disable colored output
  -h, --help             Show this help message

${C_BOLD}EXAMPLES:${C_RESET}
  ./${SCRIPT_NAME}                             # Fast inner-loop check (fmt, clippy, test)
  ./${SCRIPT_NAME} --http --flight --nocapture # Debug server integration tests
  ./${SCRIPT_NAME} -p mesodb-server --clippy --test
  ./${SCRIPT_NAME} --fuzz --fuzz-cases 500     # Heavy differential fuzz run
  ./${SCRIPT_NAME} --gate                      # Pre-release verification without benches
  ./${SCRIPT_NAME} --all -k                    # Full suite, report all results at the end
EOF
}

die() {
    init_colors
    printf "%sError:%s %s\n" "${C_BOLD}${C_RED}" "${C_RESET}" "$1" >&2
    printf "Run './%s --help' for usage.\n" "$SCRIPT_NAME" >&2
    exit 2
}

require_arg() {
    local flag="$1"
    local val="${2:-}"
    if [[ -z "$val" || "$val" == -* ]]; then
        die "Option '${flag}' requires a value."
    fi
}

# ------------------------------------------------------------------------------
# Argument Parsing
# ------------------------------------------------------------------------------
while [[ $# -gt 0 ]]; do
    case "$1" in
        --quick)
            DO_FMT=1; DO_CLIPPY=1; DO_TEST=1; ANY_SELECTED=1
            shift
            ;;
        --gate|--release-gate)
            DO_CLIPPY=1; DO_TEST=1; DO_FUZZ=1; DO_RELEASE=1; ANY_SELECTED=1
            shift
            ;;
        --all)
            DO_FMT=1; DO_CLIPPY=1; DO_TEST=1; DO_FUZZ=1; DO_RELEASE=1; DO_BENCH=1; ANY_SELECTED=1
            shift
            ;;
        --fmt)
            DO_FMT=1; ANY_SELECTED=1
            shift
            ;;
        --clippy)
            DO_CLIPPY=1; ANY_SELECTED=1
            shift
            ;;
        --test|--tests)
            DO_TEST=1; ANY_SELECTED=1
            shift
            ;;
        --server)
            DO_SERVER=1; ANY_SELECTED=1
            shift
            ;;
        --http)
            DO_HTTP=1; ANY_SELECTED=1
            shift
            ;;
        --flight)
            DO_FLIGHT=1; ANY_SELECTED=1
            shift
            ;;
        --fuzz)
            DO_FUZZ=1; ANY_SELECTED=1
            shift
            ;;
        --release)
            DO_RELEASE=1; ANY_SELECTED=1
            shift
            ;;
        --bench)
            DO_BENCH=1; ANY_SELECTED=1
            shift
            ;;
        -p|--package)
            require_arg "$1" "${2:-}"
            PACKAGE="$2"
            shift 2
            ;;
        --fuzz-cases)
            require_arg "$1" "${2:-}"
            if [[ ! "$2" =~ ^[0-9]+$ || "$2" -eq 0 ]]; then
                die "--fuzz-cases must be a positive integer (got '$2')."
            fi
            FUZZ_CASES="$2"
            shift 2
            ;;
        --bench-filter)
            require_arg "$1" "${2:-}"
            BENCH_FILTER="$2"
            DO_BENCH=1; ANY_SELECTED=1
            shift 2
            ;;
        --nocapture)
            NOCAPTURE=1
            shift
            ;;
        -k|--keep-going)
            KEEP_GOING=1
            shift
            ;;
        --dry-run)
            DRY_RUN=1
            shift
            ;;
        --no-color)
            USE_COLOR=0
            shift
            ;;
        -h|--help)
            print_help
            exit 0
            ;;
        *)
            die "Unknown argument: '$1'"
            ;;
    esac
done

init_colors

if ! command -v cargo >/dev/null 2>&1; then
    die "'cargo' not found in PATH."
fi

# Default to --quick when no step/preset is explicitly selected
if [[ "$ANY_SELECTED" -eq 0 ]]; then
    DO_FMT=1
    DO_CLIPPY=1
    DO_TEST=1
fi

# Build ordered execution queue
STEPS=()
[[ "$DO_FMT" -eq 1 ]]     && STEPS+=("fmt")
[[ "$DO_CLIPPY" -eq 1 ]]  && STEPS+=("clippy")
[[ "$DO_TEST" -eq 1 ]]    && STEPS+=("test")
[[ "$DO_SERVER" -eq 1 ]]  && STEPS+=("server")
[[ "$DO_HTTP" -eq 1 ]]    && STEPS+=("http")
[[ "$DO_FLIGHT" -eq 1 ]]  && STEPS+=("flight")
[[ "$DO_FUZZ" -eq 1 ]]    && STEPS+=("fuzz")
[[ "$DO_RELEASE" -eq 1 ]] && STEPS+=("release")
[[ "$DO_BENCH" -eq 1 ]]   && STEPS+=("bench")

TOTAL_STEPS="${#STEPS[@]}"
CURRENT_STEP=0
FAILED_COUNT=0
SUITE_START_SECONDS="$SECONDS"

trap 'printf "\n%sAborted by user (SIGINT).%s\n" "${C_YELLOW}" "${C_RESET}" >&2; exit 130' INT

# ------------------------------------------------------------------------------
# Execution Engine
# ------------------------------------------------------------------------------
run_cmd() {
    local label="$1"
    shift

    CURRENT_STEP=$((CURRENT_STEP + 1))
    printf "\n%s==> [%d/%d] %s%s\n" "${C_BOLD}${C_CYAN}" "$CURRENT_STEP" "$TOTAL_STEPS" "$label" "${C_RESET}"
    printf "%s$ %s%s\n" "${C_DIM}" "$*" "${C_RESET}"

    if [[ "$DRY_RUN" -eq 1 ]]; then
        STEP_LABELS+=("$label")
        STEP_STATUSES+=("DRY-RUN")
        STEP_DURATIONS+=("0s")
        return 0
    fi

    local start_s="$SECONDS"
    set +e
    "$@"
    local rc=$?
    set -e
    local elapsed=$((SECONDS - start_s))
    local dur
    dur="$(format_duration "$elapsed")"

    STEP_LABELS+=("$label")
    STEP_DURATIONS+=("$dur")

    if [[ "$rc" -eq 0 ]]; then
        STEP_STATUSES+=("PASS")
        printf "%s[PASS]%s %s (%s)\n" "${C_BOLD}${C_GREEN}" "${C_RESET}" "$label" "$dur"
    else
        STEP_STATUSES+=("FAIL")
        FAILED_COUNT=$((FAILED_COUNT + 1))
        printf "%s[FAIL]%s %s (exit %d, %s)\n" "${C_BOLD}${C_RED}" "${C_RESET}" "$label" "$rc" "$dur" >&2
        if [[ "$KEEP_GOING" -eq 0 ]]; then
            print_summary
            exit "$rc"
        fi
    fi

    return 0
}

report_release_binaries() {
    [[ "$DRY_RUN" -eq 1 ]] && return 0
    printf "\n%sRelease binary sizes:%s\n" "${C_BOLD}${C_BLUE}" "${C_RESET}"
    local bin
    for bin in target/release/mesodb-server target/release/mesodb-cli; do
        if [[ -f "$bin" ]]; then
            ls -lh "$bin"
        fi
    done
}

print_summary() {
    local total_elapsed=$((SECONDS - SUITE_START_SECONDS))
    local total_dur
    total_dur="$(format_duration "$total_elapsed")"

    printf "\n%s==============================================================%s\n" "${C_DIM}" "${C_RESET}"
    printf "%sSummary%s (total: %s)\n" "${C_BOLD}" "${C_RESET}" "$total_dur"
    printf "%s--------------------------------------------------------------%s\n" "${C_DIM}" "${C_RESET}"

    local i status badge
    for ((i = 0; i < ${#STEP_LABELS[@]}; i++)); do
        status="${STEP_STATUSES[$i]}"
        case "$status" in
            PASS)    badge="${C_GREEN}PASS   ${C_RESET}" ;;
            FAIL)    badge="${C_RED}FAIL   ${C_RESET}" ;;
            DRY-RUN) badge="${C_YELLOW}DRY-RUN${C_RESET}" ;;
            *)       badge="$status" ;;
        esac
        printf "  [%s]  %-40s %8s\n" "$badge" "${STEP_LABELS[$i]}" "${STEP_DURATIONS[$i]}"
    done

    printf "%s==============================================================%s\n" "${C_DIM}" "${C_RESET}"
    if [[ "$FAILED_COUNT" -eq 0 ]]; then
        printf "%sAll selected checks passed.%s\n" "${C_BOLD}${C_GREEN}" "${C_RESET}"
    else
        printf "%s%d step(s) failed.%s\n" "${C_BOLD}${C_RED}" "$FAILED_COUNT" "${C_RESET}" >&2
    fi
}

# ------------------------------------------------------------------------------
# Main
# ------------------------------------------------------------------------------
cd "$REPO_ROOT"

printf "%sMesoDB Verification Runner%s  %s(%s)%s\n" \
    "${C_BOLD}${C_MAGENTA}" "${C_RESET}" "${C_DIM}" "$REPO_ROOT" "${C_RESET}"
printf "%sSteps:%s %s\n" "${C_BOLD}" "${C_RESET}" "${STEPS[*]}"
if [[ -n "$PACKAGE" ]]; then
    printf "%sPackage filter:%s %s\n" "${C_BOLD}" "${C_RESET}" "$PACKAGE"
fi

TEST_EXTRA=()
if [[ "$NOCAPTURE" -eq 1 ]]; then
    TEST_EXTRA=(-- --nocapture)
fi

for step in "${STEPS[@]}"; do
    case "$step" in
        fmt)
            run_cmd "Format check (rustfmt)" cargo fmt --all -- --check
            ;;
        clippy)
            if [[ -n "$PACKAGE" ]]; then
                run_cmd "Clippy lints (${PACKAGE})" \
                    cargo clippy -p "$PACKAGE" --all-targets -- -D warnings
            else
                run_cmd "Clippy lints (workspace)" \
                    cargo clippy --workspace --all-targets -- -D warnings
            fi
            ;;
        test)
            if [[ -n "$PACKAGE" ]]; then
                run_cmd "Tests (${PACKAGE})" \
                    cargo test -p "$PACKAGE" ${TEST_EXTRA[@]+"${TEST_EXTRA[@]}"}
            else
                run_cmd "Tests (workspace)" \
                    cargo test --workspace ${TEST_EXTRA[@]+"${TEST_EXTRA[@]}"}
            fi
            ;;
        server)
            run_cmd "Tests (mesodb-server)" \
                cargo test -p mesodb-server ${TEST_EXTRA[@]+"${TEST_EXTRA[@]}"}
            ;;
        http)
            run_cmd "HTTP v1 integration tests" \
                cargo test -p mesodb-server --test http_v1_integration ${TEST_EXTRA[@]+"${TEST_EXTRA[@]}"}
            ;;
        flight)
            run_cmd "Arrow Flight v1 integration tests" \
                cargo test -p mesodb-server --test flight_v1_integration ${TEST_EXTRA[@]+"${TEST_EXTRA[@]}"}
            ;;
        fuzz)
            run_cmd "Differential fuzzer (${FUZZ_CASES} cases)" \
                env "PROPTEST_CASES=${FUZZ_CASES}" \
                cargo test --release -p mesodb-bench --test differential_fuzzer \
                ${TEST_EXTRA[@]+"${TEST_EXTRA[@]}"}
            ;;
        release)
            run_cmd "Release build (--release)" cargo build --release
            if [[ "${STEP_STATUSES[$((${#STEP_STATUSES[@]} - 1))]}" == "PASS" ]]; then
                report_release_binaries
            fi
            ;;
        bench)
            if [[ -n "$BENCH_FILTER" ]]; then
                run_cmd "Criterion benchmarks (${BENCH_FILTER})" \
                    cargo bench -p mesodb-bench --bench "$BENCH_FILTER"
            else
                run_cmd "Criterion benchmarks (mesodb-bench)" \
                    cargo bench -p mesodb-bench
            fi
            ;;
    esac
done

print_summary
[[ "$FAILED_COUNT" -eq 0 ]]
