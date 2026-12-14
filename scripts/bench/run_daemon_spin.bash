#!/usr/bin/env bash
set -euo pipefail
#
# A quick look at how much of the daemon's gap to kmod is the handler's
# wake-up: pin the daemon to a CPU of its own and let its handlers poll for
# requests instead of sleeping (AGNOCAST_DAEMON_RECV_SPIN_US).
#
#   source /opt/ros/humble/setup.bash && sudo -v
#   scripts/bench/run_daemon_spin.bash --output-dir results/daemon_spin
#
# Conditions:
#   base      no pinning, handlers sleep in recvmsg (today's default)
#   pin       daemon on --daemon-cpu, clients on the other CPUs, handlers sleep
#   pin_spin  as pin, and a handler polls for 20 ms after its last request
#             (a 100 Hz publisher's handler never sleeps; idle connections do)
#
# Cases: t1s2 (1 topic, 2 subscribers), t10s4, t10s32. Daemon FIFO 90, clients
# FIFO 80, 100 Hz. Applies prep_repro_env.sh (Turbo off, fixed frequency,
# C-states off) for the run and restores it afterwards.
#
# Results: <output-dir>/<condition>/<case>/iter_<n>/; compare with
#   python3 scripts/bench/compare_daemon_spin.py <output-dir>

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.bash
source "${SCRIPT_DIR}/common.bash"

OUTPUT_DIR="${BENCH_ROOT}/results/daemon_spin"
ITERATIONS=3
DURATION=10
WARMUP=2
DAEMON_CPU=7
CLIENT_CPUS="0-6"
SPIN_US=20000
CONDITIONS="base pin pin_spin"
CASES="t1s2 t10s4 t10s32"

while [[ $# -gt 0 ]]; do
  case "$1" in
  --output-dir) OUTPUT_DIR="$2"; shift 2 ;;
  --iterations) ITERATIONS="$2"; shift 2 ;;
  --duration) DURATION="$2"; shift 2 ;;
  --daemon-cpu) DAEMON_CPU="$2"; shift 2 ;;
  --client-cpus) CLIENT_CPUS="$2"; shift 2 ;;
  --spin-us) SPIN_US="$2"; shift 2 ;;
  --conditions) CONDITIONS="$2"; shift 2 ;;
  --cases) CASES="$2"; shift 2 ;;
  -h | --help) sed -n '3,22p' "${BASH_SOURCE[0]}"; exit 0 ;;
  *) die "unknown option: $1" ;;
  esac
done

[[ -n "${ROS_DISTRO:-}" ]] || die "ROS is not sourced. Run: source /opt/ros/humble/setup.bash"

sudo bash "${SCRIPT_DIR}/prep_repro_env.sh"
trap 'sudo bash "${SCRIPT_DIR}/prep_repro_env.sh" --restore || true' EXIT

# Conditions alternate within each iteration, so a slow stretch of the machine
# falls on all of them alike.
for iter in $(seq 0 $((ITERATIONS - 1))); do
  for c in ${CASES}; do
    t="${c#t}"; t="${t%%s*}"; s="${c##*s}"
    for cond in ${CONDITIONS}; do
      echo "=== iter ${iter} ${c} ${cond} ==="
      args=(--backend daemon --num-topics "${t}" --num-subscribers "${s}"
        --daemon-rt-priority 90 --iterations 1 --duration "${DURATION}" --warmup "${WARMUP}"
        --output-dir "${OUTPUT_DIR}/${cond}/${c}/run_${iter}")
      case "${cond}" in
      base) ;;
      pin) args+=(--daemon-cpus "${DAEMON_CPU}" --client-cpus "${CLIENT_CPUS}") ;;
      pin_spin) args+=(--daemon-cpus "${DAEMON_CPU}" --client-cpus "${CLIENT_CPUS}"
        --daemon-env "AGNOCAST_DAEMON_RECV_SPIN_US=${SPIN_US}") ;;
      *) die "unknown condition ${cond}" ;;
      esac
      "${SCRIPT_DIR}/run_bench.bash" "${args[@]}"
    done
  done
done
