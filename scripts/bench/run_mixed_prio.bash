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
# Per-thread connections throughout. Conditions:
#
#   base         handlers at the daemon's FIFO 90 (today's default)
#   follow_nopi  handlers at their client thread's priority, locks without the
#                priority ceiling: a low handler holding the topic lock can be
#                preempted by the load, and thread 0 waits behind it
#   follow       handlers at their client thread's priority, locks at the ceiling
#
# Results: <output-dir>/<condition>/iter_<n>/ (hog.csv: the load's lateness);
# compare with python3 scripts/bench/compare_mixed_prio.py <output-dir>

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.bash
source "${SCRIPT_DIR}/common.bash"

OUTPUT_DIR="${BENCH_ROOT}/results/mixed_prio"
ITERATIONS=3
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
  -h | --help) sed -n '3,22p' "${BASH_SOURCE[0]}"; exit 0 ;;
  *) die "unknown option: $1" ;;
  esac
done

daemon_env() {
  case "$1" in
  base) echo "" ;;
  follow_nopi) echo "AGNOCAST_DAEMON_FOLLOW_CLIENT_PRIO=1 AGNOCAST_DAEMON_NO_PRIO_CEILING=1" ;;
  follow) echo "AGNOCAST_DAEMON_FOLLOW_CLIENT_PRIO=1" ;;
  *) die "unknown condition $1" ;;
  esac
}

for cond in ${CONDITIONS}; do
  echo "=== ${cond} ==="
  denv="$(daemon_env "${cond}")"
  args=(--backend daemon --num-topics 4 --num-subscribers 2 --pub-threads --pub-shared-topic
    --pub-high-prio-thread 0 --pub-high-prio 85 --sub-rt-priority 85
    --daemon-rt-priority 90 --cpus "${CPU}" --hog "${HOG}"
    --client-env AGNOCAST_DAEMON_CONN_PER_THREAD=1
    --iterations "${ITERATIONS}" --duration "${DURATION}" --warmup "${WARMUP}"
    --output-dir "${OUTPUT_DIR}/${cond}")
  [[ -n "${denv}" ]] && args+=(--daemon-env "${denv}")
  "${SCRIPT_DIR}/run_bench.bash" "${args[@]}"
done
