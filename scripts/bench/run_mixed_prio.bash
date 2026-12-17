#!/usr/bin/env bash
set -euo pipefail
#
# Mixed-priority experiment: does a request run at the priority of the thread
# that waits for it, without priority inversion on the daemon's locks?
#
#   sudo -v && scripts/bench/run_mixed_prio.bash --output-dir results/mixed_prio
#
# One publisher process with 4 threads on one shared topic: thread 0 at
# SCHED_FIFO 85, threads 1-3 at 80. Subscribers at 85. A periodic load
# (rt_hog.c) at SCHED_FIFO 82 runs between the two. Everything, the daemon
# (FIFO 90) included, is pinned to one CPU, so the three compete for it.
# Per-thread connections throughout. Applies prep_repro_env.sh (C-states off)
# for the run and restores it afterwards. Conditions:
#
#   base         handlers at the daemon's FIFO 90 (today's default)
#   follow_nopi  handlers at their client thread's priority, locks without the
#                priority ceiling: a low handler holding the topic lock can be
#                preempted by the load, and thread 0 waits behind it
#   follow       handlers at their client thread's priority, locks at the ceiling
#   follow_prev  follow with another daemon binary given by PREV_DAEMON_BIN, to
#                compare a change of the daemon in the same run (opt-in: name
#                it with --conditions)
#
# Results: <output-dir>/<condition>/run_<n>/iter_0/ (hog.csv: the load's lateness);
# compare with python3 scripts/bench/compare_mixed_prio.py <output-dir>

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.bash
source "${SCRIPT_DIR}/common.bash"

OUTPUT_DIR="${BENCH_ROOT}/results/mixed_prio"
ITERATIONS=5
DURATION=10
WARMUP=2
CPU=2
HOG="82:1000:300"
CONDITIONS="base follow_nopi follow"

while [[ $# -gt 0 ]]; do
  case "$1" in
  --output-dir) OUTPUT_DIR="$2"; shift 2 ;;
  --iterations) ITERATIONS="$2"; shift 2 ;;
  --duration) DURATION="$2"; shift 2 ;;
  --warmup) WARMUP="$2"; shift 2 ;;
  --cpu) CPU="$2"; shift 2 ;;
  --hog) HOG="$2"; shift 2 ;;
  --conditions) CONDITIONS="$2"; shift 2 ;;
  -h | --help) sed -n '3,25p' "${BASH_SOURCE[0]}"; exit 0 ;;
  *) die "unknown option: $1" ;;
  esac
done

daemon_env() {
  case "$1" in
  base) echo "" ;;
  follow_nopi) echo "AGNOCAST_DAEMON_FOLLOW_CLIENT_PRIO=1 AGNOCAST_DAEMON_NO_PRIO_CEILING=1" ;;
  follow | follow_prev) echo "AGNOCAST_DAEMON_FOLLOW_CLIENT_PRIO=1" ;;
  *) die "unknown condition $1" ;;
  esac
}

if [[ " ${CONDITIONS} " == *" follow_prev "* ]]; then
  [[ -x "${PREV_DAEMON_BIN:-}" ]] || die "follow_prev needs PREV_DAEMON_BIN, an agnocast_daemon binary"
fi

[[ -n "${ROS_DISTRO:-}" ]] || die "ROS is not sourced. Run: source /opt/ros/humble/setup.bash"

# Turbo off, fixed frequency, C-states off: otherwise every idle wake-up costs
# 100+ us here, which buries the differences this experiment looks for.
sudo bash "${SCRIPT_DIR}/prep_repro_env.sh"
trap 'sudo bash "${SCRIPT_DIR}/prep_repro_env.sh" --restore || true' EXIT

# Conditions alternate within each iteration, so a slow stretch of the machine
# falls on all of them alike.
for iter in $(seq 0 $((ITERATIONS - 1))); do
  for cond in ${CONDITIONS}; do
    echo "=== iter ${iter} ${cond} ==="
    denv="$(daemon_env "${cond}")"
    args=(--backend daemon --num-topics 4 --num-subscribers 2 --pub-threads --pub-shared-topic
      --pub-high-prio-thread 0 --pub-high-prio 85 --sub-rt-priority 85
      --daemon-rt-priority 90 --cpus "${CPU}" --hog "${HOG}"
      --client-env AGNOCAST_DAEMON_CONN_PER_THREAD=1
      --iterations 1 --duration "${DURATION}" --warmup "${WARMUP}"
      --output-dir "${OUTPUT_DIR}/${cond}/run_${iter}")
    [[ -n "${denv}" ]] && args+=(--daemon-env "${denv}")
    bin="${AGNOCAST_DAEMON_BIN}"
    [[ "${cond}" == follow_prev ]] && bin="${PREV_DAEMON_BIN}"
    AGNOCAST_DAEMON_BIN="${bin}" "${SCRIPT_DIR}/run_bench.bash" "${args[@]}"
  done
done
