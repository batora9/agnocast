#!/usr/bin/env bash
set -euo pipefail
#
# A/B check of a suspected daemon regression: run the same cases against two
# daemon binaries, alternating them within each iteration so that a slow
# stretch of the machine falls on both alike. Only the daemon differs; the
# clients come from the one ws/daemon build.
#
#   source /opt/ros/humble/setup.bash && sudo -v
#   scripts/bench/run_daemon_regression.bash --old ws/daemon_bins/agnocast_daemon_5fcba495 \
#     --output-dir results/daemon_regression
#
# Default cases: the paper's 4-subscriber points (t10s4 t20s4 t40s4 t60s4),
# whose e2e p50 rose 5-13% between 2026-12-07 and 2026-12-13, with t10s2 and
# t10s8 as controls. Daemon FIFO 90, clients FIFO 80, 100 Hz. Applies
# prep_repro_env.sh (Turbo off, fixed frequency, C-states off) for the run.
#
# Results: <output-dir>/{old,new}/<case>/run_<n>/iter_0/; compare with
#   python3 scripts/bench/compare_daemon_spin.py <output-dir>

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.bash
source "${SCRIPT_DIR}/common.bash"

OUTPUT_DIR="${BENCH_ROOT}/results/daemon_regression"
ITERATIONS=3
DURATION=10
WARMUP=2
OLD_BIN=""
NEW_BIN="${AGNOCAST_ROOT}/agnocast_daemon/build/agnocast_daemon"
CASES="t10s2 t10s4 t10s8 t20s4 t40s4 t60s4"

while [[ $# -gt 0 ]]; do
  case "$1" in
  --old) OLD_BIN="$2"; shift 2 ;;
  --new) NEW_BIN="$2"; shift 2 ;;
  --output-dir) OUTPUT_DIR="$2"; shift 2 ;;
  --iterations) ITERATIONS="$2"; shift 2 ;;
  --duration) DURATION="$2"; shift 2 ;;
  --cases) CASES="$2"; shift 2 ;;
  -h | --help) sed -n '3,19p' "${BASH_SOURCE[0]}"; exit 0 ;;
  *) die "unknown option: $1" ;;
  esac
done

[[ -n "${ROS_DISTRO:-}" ]] || die "ROS is not sourced. Run: source /opt/ros/humble/setup.bash"
[[ -x "${OLD_BIN}" ]] || die "--old: no daemon binary at '${OLD_BIN}'"
[[ -x "${NEW_BIN}" ]] || die "--new: no daemon binary at '${NEW_BIN}'"
OLD_BIN="$(realpath "${OLD_BIN}")"
NEW_BIN="$(realpath "${NEW_BIN}")"

sudo bash "${SCRIPT_DIR}/prep_repro_env.sh"
trap 'sudo bash "${SCRIPT_DIR}/prep_repro_env.sh" --restore || true' EXIT

for iter in $(seq 0 $((ITERATIONS - 1))); do
  for c in ${CASES}; do
    t="${c#t}"; t="${t%%s*}"; s="${c##*s}"
    # Swap the order every iteration, so neither binary always runs first.
    order="old new"
    (( iter % 2 == 1 )) && order="new old"
    for which in ${order}; do
      bin="${OLD_BIN}"
      [[ "${which}" == "new" ]] && bin="${NEW_BIN}"
      echo "=== iter ${iter} ${c} ${which} ==="
      AGNOCAST_DAEMON_BIN="${bin}" "${SCRIPT_DIR}/run_bench.bash" --backend daemon \
        --num-topics "${t}" --num-subscribers "${s}" --daemon-rt-priority 90 \
        --iterations 1 --duration "${DURATION}" --warmup "${WARMUP}" \
        --output-dir "${OUTPUT_DIR}/${which}/${c}/run_${iter}"
    done
  done
done
