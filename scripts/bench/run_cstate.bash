#!/usr/bin/env bash
set -euo pipefail
#
# Does waking from deep CPU idle states (C-states) set the e2e latency floor?
# Runs the subscriber fan-out cases with C-states allowed and with them held off
# through /dev/cpu_dma_latency (a 0 us request keeps every CPU in POLL while it
# is held open). Needs root (RT scheduling and /dev/cpu_dma_latency).
#
#   sudo -v && scripts/bench/run_cstate.bash
#
# Cases (1 topic, 1 publisher process, 100 Hz, S subscribers each in its own
# process): s4 s8 s16 s32. Modes: cstate_on (as the machine is), cstate_off.
# Per run, <case dir>/cpuidle.txt has how often every idle state was entered
# across all CPUs, to confirm cstate_off really stayed out of them.
#
# Results: <output-dir>/<mode>/<case>/iter_<n>/; compare with
#   python3 scripts/bench/compare_notify_parallel.py <output-dir>

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.bash
source "${SCRIPT_DIR}/common.bash"

OUTPUT_DIR="${BENCH_ROOT}/results/cstate"
ITERATIONS=3
DURATION=10
WARMUP=2
DAEMON_RT=90
CASES="s4 s8 s16 s32"
MODES="cstate_on cstate_off"

while [[ $# -gt 0 ]]; do
  case "$1" in
  --output-dir) OUTPUT_DIR="$2"; shift 2 ;;
  --iterations) ITERATIONS="$2"; shift 2 ;;
  --duration) DURATION="$2"; shift 2 ;;
  --warmup) WARMUP="$2"; shift 2 ;;
  --cases) CASES="$2"; shift 2 ;;
  --modes) MODES="$2"; shift 2 ;;
  -h | --help) sed -n '3,17p' "${BASH_SOURCE[0]}"; exit 0 ;;
  *) die "unknown option: $1" ;;
  esac
done

sudo -n true 2>/dev/null || sudo -v || die "sudo is required"

HOLDER_PID=""
hold_cstates_off() {
  # The request lasts as long as the file stays open.
  sudo bash -c 'exec 3>/dev/cpu_dma_latency; printf "\x00\x00\x00\x00" >&3; exec sleep infinity' &
  HOLDER_PID=$!
  sleep 1
}
release_cstates() {
  if [[ -n "${HOLDER_PID}" ]]; then
    sudo pkill -TERM -P "${HOLDER_PID}" 2>/dev/null || true
    sudo kill -TERM "${HOLDER_PID}" 2>/dev/null || true
    wait "${HOLDER_PID}" 2>/dev/null || true
    HOLDER_PID=""
  fi
}
trap release_cstates EXIT

idle_usage() {
  # "<state name> <entries summed over every CPU>" per idle state
  local d
  for d in /sys/devices/system/cpu/cpu0/cpuidle/state*; do
    local s n
    s=$(basename "${d}")
    n=$(cat "${d}/name")
    echo "${n} $(cat /sys/devices/system/cpu/cpu*/cpuidle/"${s}"/usage | paste -sd+ | bc)"
  done
}

mkdir -p "${OUTPUT_DIR}"
{
  echo "date: $(date -Iseconds)"
  echo "commit: $(git -C "${BENCH_ROOT}" rev-parse --short HEAD) (+ working tree)"
  echo "daemon_rt=${DAEMON_RT} iterations=${ITERATIONS} duration=${DURATION} warmup=${WARMUP}"
  echo "host: $(nproc) CPUs, $(uname -r), $(lscpu | sed -n 's/^Model name: *//p')"
  echo "cpuidle: $(cat /sys/devices/system/cpu/cpuidle/current_driver) / $(cat /sys/devices/system/cpu/cpuidle/current_governor_ro 2>/dev/null || true)"
  echo "cpufreq governor: $(cat /sys/devices/system/cpu/cpufreq/policy0/scaling_governor 2>/dev/null || echo n/a)"
} >"${OUTPUT_DIR}/run_info.txt"
cat "${OUTPUT_DIR}/run_info.txt"

# Interleave the modes per case so that slow drift of the machine hits both.
for c in ${CASES}; do
  for m in ${MODES}; do
    echo "=== ${c} / ${m} ==="
    d="${OUTPUT_DIR}/${m}/${c}"
    mkdir -p "${d}"
    case "${m}" in
    cstate_on) ;;
    cstate_off) hold_cstates_off ;;
    *) die "unknown mode ${m}" ;;
    esac
    before=$(idle_usage)
    "${SCRIPT_DIR}/run_bench.bash" --backend daemon \
      --daemon-rt-priority "${DAEMON_RT}" --rate-hz 100 \
      --duration "${DURATION}" --warmup "${WARMUP}" --iterations "${ITERATIONS}" \
      --num-topics 1 --num-subscribers "${c#s}" --output-dir "${d}"
    after=$(idle_usage)
    release_cstates
    paste <(echo "${before}") <(echo "${after}") |
      awk '{printf "%-6s entries %d\n", $1, $4 - $2}' >"${d}/cpuidle.txt"
    echo "  idle-state entries during the run:"
    sed 's/^/    /' "${d}/cpuidle.txt"
  done
done

python3 "${SCRIPT_DIR}/compare_notify_parallel.py" "${OUTPUT_DIR}" | tee "${OUTPUT_DIR}/compare.txt"
