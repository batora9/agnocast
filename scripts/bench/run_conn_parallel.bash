#!/usr/bin/env bash
set -euo pipefail
#
# socket_mtx: one connection per process (serial) against one connection per
# thread for the frequent requests (AGNOCAST_DAEMON_CONN_PER_THREAD=1).
#
#   sudo -v && scripts/bench/run_conn_parallel.bash                 # RT, as the paper
#   scripts/bench/run_conn_parallel.bash --no-rt --output-dir ...   # no root needed
#
# Cases (R = 100 Hz, S subscribers per topic, each in its own process):
#   paper_t10s4   10 publisher processes, S=4         (the paper's setting: must not regress)
#   thr1_s2       1 publisher process, 1 thread,  S=2 (per-thread connection overhead alone)
#   thr4_s2       1 publisher process, 4 threads, S=2 (threads tick together)
#   thr8_s2       1 publisher process, 8 threads, S=2
#   thr4hi_s2     as thr4_s2, thread 0 at SCHED_FIFO 85 (the others 80)
#
# Results: <output-dir>/<serial|perthread>/<case>/iter_<n>/; compare with
#   python3 scripts/bench/compare_conn_parallel.py <output-dir>

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.bash
source "${SCRIPT_DIR}/common.bash"

OUTPUT_DIR="${BENCH_ROOT}/results/conn_parallel"
ITERATIONS=3
DURATION=10
WARMUP=2
DAEMON_RT=90
RT_ARGS=()
CASES="paper_t10s4 thr1_s2 thr4_s2 thr8_s2 thr4hi_s2"
MODES="serial perthread"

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
  -h | --help) sed -n '3,19p' "${BASH_SOURCE[0]}"; exit 0 ;;
  *) die "unknown option: $1" ;;
  esac
done

case_args() {
  case "$1" in
  paper_t10s4) echo "--num-topics 10 --num-subscribers 4" ;;
  thr1_s2) echo "--num-topics 1 --num-subscribers 2 --pub-threads" ;;
  thr4_s2) echo "--num-topics 4 --num-subscribers 2 --pub-threads" ;;
  thr8_s2) echo "--num-topics 8 --num-subscribers 2 --pub-threads" ;;
  thr4hi_s2) echo "--num-topics 4 --num-subscribers 2 --pub-threads --pub-high-prio-thread 0 --pub-high-prio 85" ;;
  *) die "unknown case $1" ;;
  esac
}

mode_env() {
  case "$1" in
  serial) echo "" ;;
  perthread) echo "AGNOCAST_DAEMON_CONN_PER_THREAD=1" ;;
  *) die "unknown mode $1" ;;
  esac
}

mkdir -p "${OUTPUT_DIR}"
{
  echo "date: $(date -Iseconds)"
  echo "commit: $(git -C "${BENCH_ROOT}" rev-parse --short HEAD) (+ working tree)"
  echo "rt: ${RT_ARGS[*]:-rt} daemon_rt=${DAEMON_RT} iterations=${ITERATIONS} duration=${DURATION} warmup=${WARMUP}"
  echo "host: $(nproc) CPUs, $(uname -r)"
} >"${OUTPUT_DIR}/run_info.txt"

# Interleave the modes per case so that slow drift of the machine hits both.
for c in ${CASES}; do
  for m in ${MODES}; do
    echo "=== ${c} / ${m} ==="
    # shellcheck disable=SC2046
    "${SCRIPT_DIR}/run_bench.bash" --backend daemon "${RT_ARGS[@]}" \
      --daemon-rt-priority "${DAEMON_RT}" --rate-hz 100 \
      --duration "${DURATION}" --warmup "${WARMUP}" --iterations "${ITERATIONS}" \
      $(case_args "${c}") --client-env "$(mode_env "${m}")" \
      --output-dir "${OUTPUT_DIR}/${m}/${c}"
  done
done

python3 "${SCRIPT_DIR}/compare_conn_parallel.py" "${OUTPUT_DIR}" | tee "${OUTPUT_DIR}/compare.txt"
