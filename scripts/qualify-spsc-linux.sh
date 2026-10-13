#!/usr/bin/env bash

set -euo pipefail

usage() {
    cat >&2 <<'EOF'
Usage:
  qualify-spsc-linux.sh --producer-cpu P --consumer-cpu C --warmup 15s \
    --duration Ns --record-candidate OUTPUT.json
  qualify-spsc-linux.sh --producer-cpu P --consumer-cpu C --warmup 15s \
    --duration Ns --baseline BASELINE.json \
    --max-throughput-regression-percent 10 \
    --max-latency-regression-percent 10 --output OUTPUT.json

P and C must be distinct, online CPUs on distinct physical cores and reserved
exclusively for this run. Warmup and duration use positive whole seconds.
EOF
}

fail() {
    echo "ERROR: $*" >&2
    exit 1
}

tree_is_clean() {
    local tree_status
    tree_status=$(git -C "$1" status --porcelain --untracked-files=all) || return 2
    [[ -z "$tree_status" ]]
}

self_test_dirty_gate() {
    local directory non_repository
    directory=$(mktemp -d)
    non_repository=$(mktemp -d)
    trap 'rm -rf "$directory" "$non_repository"' RETURN
    git -C "$directory" init -q
    git -C "$directory" config user.name spsc-gate-test
    git -C "$directory" config user.email spsc-gate-test@example.invalid
    echo clean > "$directory/tracked"
    git -C "$directory" add tracked
    git -C "$directory" commit -qm baseline
    tree_is_clean "$directory" || fail "dirty-gate self-test rejected a clean tree"
    echo dirty >> "$directory/tracked"
    if tree_is_clean "$directory"; then
        fail "dirty-gate self-test accepted a modified tracked file"
    fi
    git -C "$directory" checkout -q -- tracked
    echo untracked > "$directory/untracked"
    if tree_is_clean "$directory"; then
        fail "dirty-gate self-test accepted an untracked file"
    fi
    if tree_is_clean "$non_repository" 2>/dev/null; then
        fail "dirty-gate self-test accepted a failed git status"
    fi
    echo "PASS: dirty, untracked, and unreadable repository states are rejected"
}

if [[ ${1:-} == --self-test-dirty-gate ]]; then
    [[ $# -eq 1 ]] || fail "--self-test-dirty-gate accepts no other arguments"
    self_test_dirty_gate
    exit 0
fi

producer_cpu=
consumer_cpu=
warmup=
duration=
mode=
output=
baseline=
throughput_limit=
latency_limit=

while (($#)); do
    case "$1" in
        --producer-cpu) [[ $# -ge 2 ]] || fail "$1 requires a value"; producer_cpu=$2; shift 2 ;;
        --consumer-cpu) [[ $# -ge 2 ]] || fail "$1 requires a value"; consumer_cpu=$2; shift 2 ;;
        --warmup) [[ $# -ge 2 ]] || fail "$1 requires a value"; warmup=$2; shift 2 ;;
        --duration) [[ $# -ge 2 ]] || fail "$1 requires a value"; duration=$2; shift 2 ;;
        --record-candidate)
            [[ $# -ge 2 ]] || fail "$1 requires a value"
            [[ -z "$mode" ]] || fail "qualification modes are mutually exclusive"
            mode=record-candidate; output=$2; shift 2
            ;;
        --baseline)
            [[ $# -ge 2 ]] || fail "$1 requires a value"
            [[ -z "$mode" ]] || fail "qualification modes are mutually exclusive"
            mode=baseline; baseline=$2; shift 2
            ;;
        --max-throughput-regression-percent) [[ $# -ge 2 ]] || fail "$1 requires a value"; throughput_limit=$2; shift 2 ;;
        --max-latency-regression-percent) [[ $# -ge 2 ]] || fail "$1 requires a value"; latency_limit=$2; shift 2 ;;
        --output) [[ $# -ge 2 ]] || fail "$1 requires a value"; output=$2; shift 2 ;;
        -h|--help) usage; exit 0 ;;
        *) usage; fail "unknown argument: $1" ;;
    esac
done

[[ $(uname -s) == Linux ]] || fail "Linux is required"
case "$(uname -m)" in
    x86_64|aarch64) ;;
    *) fail "only Linux amd64 and arm64 are eligible" ;;
esac
[[ "$producer_cpu" =~ ^[0-9]+$ ]] || fail "--producer-cpu must be a non-negative integer"
[[ "$consumer_cpu" =~ ^[0-9]+$ ]] || fail "--consumer-cpu must be a non-negative integer"
[[ "$producer_cpu" != "$consumer_cpu" ]] || fail "producer and consumer CPUs must be distinct"
[[ "$warmup" =~ ^([0-9]+)s$ ]] || fail "--warmup must use positive whole seconds, for example 15s"
warmup_seconds=${BASH_REMATCH[1]}
((warmup_seconds >= 15)) || fail "--warmup must be at least 15s"
[[ "$duration" =~ ^([0-9]+)s$ ]] || fail "--duration must use positive whole seconds, for example 30s"
duration_seconds=${BASH_REMATCH[1]}
((duration_seconds > 0)) || fail "--duration must be positive"
[[ -n "$mode" ]] || fail "exactly one qualification mode is required"

for cpu in "$producer_cpu" "$consumer_cpu"; do
    [[ -d "/sys/devices/system/cpu/cpu${cpu}" ]] || fail "CPU ${cpu} does not exist"
    if [[ -f "/sys/devices/system/cpu/cpu${cpu}/online" ]]; then
        [[ $(<"/sys/devices/system/cpu/cpu${cpu}/online") == 1 ]] || fail "CPU ${cpu} is offline"
    fi
done

producer_package=$(<"/sys/devices/system/cpu/cpu${producer_cpu}/topology/physical_package_id")
producer_core=$(<"/sys/devices/system/cpu/cpu${producer_cpu}/topology/core_id")
consumer_package=$(<"/sys/devices/system/cpu/cpu${consumer_cpu}/topology/physical_package_id")
consumer_core=$(<"/sys/devices/system/cpu/cpu${consumer_cpu}/topology/core_id")
[[ "${producer_package}:${producer_core}" != "${consumer_package}:${consumer_core}" ]] || \
    fail "producer and consumer CPUs are sibling threads on the same physical core"

if [[ "$mode" == record-candidate ]]; then
    [[ -n "$output" ]] || fail "--record-candidate requires an output path"
    [[ -z "$baseline" && -z "$throughput_limit" && -z "$latency_limit" ]] || \
        fail "record-candidate mode must not include baseline options"
else
    [[ -f "$baseline" ]] || fail "baseline does not exist: $baseline"
    [[ -n "$output" ]] || fail "baseline mode requires --output"
    [[ "$output" != "$baseline" ]] || fail "output must not overwrite the baseline"
    [[ "$throughput_limit" == 10 ]] || fail "approved throughput regression limit is exactly 10 percent"
    [[ "$latency_limit" == 10 ]] || fail "approved latency regression limit is exactly 10 percent"
fi

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$repo_root"
tree_is_clean "$repo_root" || fail "qualification requires a clean git worktree with no modified or untracked files"
commit=$(git rev-parse HEAD)
timeout_seconds=$((warmup_seconds + duration_seconds + 120))

echo "Running deterministic race stress before the pinned qualification..."
go test ./aeron/ringbuffer -run '^TestOneToOneQualificationBaselineGate$' -count=1
go test -race ./aeron/ringbuffer -run '^TestOneToOneConcurrent' -count=1 -timeout=10m

echo "Running pinned SPSC qualification; CPUs must already be exclusively reserved..."
SPSC_QUALIFY=1 \
SPSC_PRODUCER_CPU="$producer_cpu" \
SPSC_CONSUMER_CPU="$consumer_cpu" \
SPSC_WARMUP="$warmup" \
SPSC_DURATION="$duration" \
SPSC_MODE="$mode" \
SPSC_OUTPUT="$output" \
SPSC_BASELINE="$baseline" \
SPSC_MAX_THROUGHPUT_REGRESSION="$throughput_limit" \
SPSC_MAX_LATENCY_REGRESSION="$latency_limit" \
SPSC_COMMIT="$commit" \
go test ./aeron/ringbuffer -run '^TestOneToOneLinuxQualification$' -count=1 -timeout="${timeout_seconds}s" -v

[[ -s "$output" ]] || fail "qualification did not produce JSON: $output"
if [[ "$mode" == record-candidate ]]; then
    grep -q '"status": "NOT_QUALIFIED"' "$output" || fail "candidate JSON is not marked NOT_QUALIFIED"
    echo "NOT_QUALIFIED: candidate metrics recorded at $output"
else
    grep -q '"status": "PASS"' "$output" || fail "baseline gate did not produce PASS"
    echo "PASS: pinned Linux SPSC candidate is within the frozen 10 percent gates"
fi
