#!/usr/bin/env bash
set -euo pipefail
#
# Subscriber wakeup: serial eventfd writes against the daemon's NotifyPool
# (AGNOCAST_DAEMON_NOTIFY_THREADS helper threads share one publish's writes).
#
# NotifyPool has since been removed (it shortened no case, 2026-12-06); the
# pool modes need a daemon built from d8657263. On a later daemon the
# environment switches are ignored and every mode is serial.
#
#   sudo -v && scripts/bench/run_notify_parallel.bash                    # RT, all CPUs
#   sudo -v && taskset -c 0-3 scripts/bench/run_notify_parallel.bash \
#     --output-dir results/notify_parallel_4cpu                           # fewer cores
#   scripts/bench/run_notify_parallel.bash --no-rt --output-dir ...      # no root needed
#
# Cases (1 topic, 1 publisher process, 100 Hz, S subscribers each in its own
# process): s4 s8 s16 s32.
# Modes: serial (no helpers), pool1, pool3 (helper threads). NOTIFY_MIN=2, so
# the pool takes every fan-out of the cases, s4 included.
# The helpers inherit the daemon's SCHED_FIFO priority (90 by default), above
# the subscribers (80).
#
# Results: <output-dir>/<mode>/<case>/iter_<n>/; compare with
#   python3 scripts/bench/compare_notify_parallel.py <output-dir>

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.bash
source "${SCRIPT_DIR}/common.bash"

OUTPUT_DIR="${BENCH_ROOT}/results/notify_parallel"
ITERATIONS=3
DURATION=10
WARMUP=2
DAEMON_RT=90
RT_ARGS=()
CASES="s4 s8 s16 s32"
MODES="serial pool1 pool3"

while [[ $# -gt 0 ]]; do
  case "$1" in
  --output-dir) OUTPUT_DIR="$2"; shift 2 ;;
  --iterations) ITERATIONS="$2"; shift 2 ;;
  --duration) DURATION="$2"; shift 2 ;;
  --warmup) WARMUP="$2"; shift 2 ;;
  --daemon-rt-priority) DAEMON_RT="$2"; shift 2 ;;
  --cases) CASES="$2"; shift 2 ;;
  --modes) MODES="$2"; shift 2 ;;
  --no-rt) RT_ARGS=(--no-rt); DAEMON_RT=0; shift ;;
  -h | --help) sed -n '3,20p' "${BASH_SOURCE[0]}"; exit 0 ;;
  *) die "unknown option: $1" ;;
  esac
done

case_args() {
  case "$1" in
  s[0-9]*) echo "--num-topics 1 --num-subscribers ${1#s}" ;;
  *) die "unknown case $1" ;;
  esac
}

mode_env() {
  case "$1" in
  serial) echo "AGNOCAST_DAEMON_NOTIFY_THREADS=0" ;;
  pool[0-9]*) echo "AGNOCAST_DAEMON_NOTIFY_THREADS=${1#pool} AGNOCAST_DAEMON_NOTIFY_MIN=2" ;;
  *) die "unknown mode $1" ;;
  esac
}

mkdir -p "${OUTPUT_DIR}"
{
  echo "date: $(date -Iseconds)"
  echo "commit: $(git -C "${BENCH_ROOT}" rev-parse --short HEAD) (+ working tree)"
  echo "rt: ${RT_ARGS[*]:-rt} daemon_rt=${DAEMON_RT} iterations=${ITERATIONS} duration=${DURATION} warmup=${WARMUP}"
  echo "host: $(nproc) CPUs usable (affinity $(taskset -pc $$ | sed 's/.*: //')), $(uname -r)"
} >"${OUTPUT_DIR}/run_info.txt"
cat "${OUTPUT_DIR}/run_info.txt"

# Interleave the modes per case so that slow drift of the machine hits all.
for c in ${CASES}; do
  for m in ${MODES}; do
    echo "=== ${c} / ${m} ==="
    # shellcheck disable=SC2046
    "${SCRIPT_DIR}/run_bench.bash" --backend daemon "${RT_ARGS[@]}" \
      --daemon-rt-priority "${DAEMON_RT}" --rate-hz 100 \
      --duration "${DURATION}" --warmup "${WARMUP}" --iterations "${ITERATIONS}" \
      $(case_args "${c}") --daemon-env "$(mode_env "${m}")" \
      --output-dir "${OUTPUT_DIR}/${m}/${c}"
  done
done

python3 "${SCRIPT_DIR}/compare_notify_parallel.py" "${OUTPUT_DIR}" | tee "${OUTPUT_DIR}/compare.txt"
