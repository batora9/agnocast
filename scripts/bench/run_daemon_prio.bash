#!/usr/bin/env bash
set -euo pipefail
#
# Are the receive / req tails the FIFO 90 daemon handlers preempting the FIFO 80
# clients? Runs the same cases with the daemon at FIFO 90 (the default) and at
# FIFO 80, alternating the two within each iteration so that a slow stretch of
# the machine falls on both alike. SCHED_FIFO threads of equal priority do not
# preempt each other, so at 80 a handler can no longer interrupt a client: if
# the tails are that preemption, they shrink at 80. The handlers may in turn
# wait behind the woken subscribers, which would show as a longer ipc_up.
#
#   source /opt/ros/humble/setup.bash && sudo -v
#   scripts/bench/run_daemon_prio.bash --output-dir results/daemon_prio
#
# Default cases t10s4 t10s8 t10s16 t10s32 (receive tails of 25-130 us at 90)
# and t1s2 (low load). Clients FIFO 80, 100 Hz. Applies prep_repro_env.sh for
# the run.
#
# Options: --cases, --iterations (default 3), --duration (default 10),
# --output-dir.
#
# Results: <output-dir>/{prio90,prio80}/<case>/run_<n>/iter_0/; compare with
#   python3 scripts/bench/compare_daemon_spin.py <output-dir>

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.bash
source "${SCRIPT_DIR}/common.bash"

OUTPUT_DIR="${BENCH_ROOT}/results/daemon_prio"
ITERATIONS=3
DURATION=10
WARMUP=2
CASES="t10s4 t10s8 t10s16 t10s32 t1s2"

while [[ $# -gt 0 ]]; do
  case "$1" in
  --output-dir) OUTPUT_DIR="$2"; shift 2 ;;
  --iterations) ITERATIONS="$2"; shift 2 ;;
  --duration) DURATION="$2"; shift 2 ;;
  --cases) CASES="$2"; shift 2 ;;
  -h | --help) sed -n '3,23p' "${BASH_SOURCE[0]}"; exit 0 ;;
  *) die "unknown option: $1" ;;
  esac
done

[[ -n "${ROS_DISTRO:-}" ]] || die "ROS is not sourced. Run: source /opt/ros/humble/setup.bash"

sudo bash "${SCRIPT_DIR}/prep_repro_env.sh"
trap 'sudo bash "${SCRIPT_DIR}/prep_repro_env.sh" --restore || true' EXIT

for iter in $(seq 0 $((ITERATIONS - 1))); do
  for c in ${CASES}; do
    t="${c#t}"; t="${t%%s*}"; s="${c##*s}"
    # Swap the order every iteration, so neither priority always runs first.
    order="90 80"
    (( iter % 2 == 1 )) && order="80 90"
    for prio in ${order}; do
      echo "=== iter ${iter} ${c} daemon FIFO ${prio} ==="
      "${SCRIPT_DIR}/run_bench.bash" --backend daemon \
        --num-topics "${t}" --num-subscribers "${s}" --daemon-rt-priority "${prio}" \
        --iterations 1 --duration "${DURATION}" --warmup "${WARMUP}" \
        --output-dir "${OUTPUT_DIR}/prio${prio}/${c}/run_${iter}"
    done
  done
done
