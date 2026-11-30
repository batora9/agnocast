#!/usr/bin/env bash
set -euo pipefail
#
# Sweep B (topics=10, subscribers 1..32, 100 Hz) for daemon variants that differ
# only in environment switches of agnocast_daemon:
#
#   base     AGNOCAST_DAEMON_FAST_PUSH=0  AGNOCAST_DAEMON_NOTIFY_THREADS=0
#   fast     AGNOCAST_DAEMON_FAST_PUSH=1  AGNOCAST_DAEMON_NOTIFY_THREADS=0
#   notify   AGNOCAST_DAEMON_FAST_PUSH=0  AGNOCAST_DAEMON_NOTIFY_THREADS=$NOTIFY_THREADS
#   both     AGNOCAST_DAEMON_FAST_PUSH=1  AGNOCAST_DAEMON_NOTIFY_THREADS=$NOTIFY_THREADS
#
# run_bench.bash starts the daemon as "sudo chrt -f N <bin>", and sudo drops the
# caller's environment, so each variant gets a wrapper that sets its switches
# and execs the real daemon (the process keeps the name agnocast_daemon).
#
#   source /opt/ros/humble/setup.bash
#   sudo bash scripts/bench/prep_repro_env.sh
#   bash scripts/bench/run_push_variants.bash
#   sudo bash scripts/bench/prep_repro_env.sh --restore
#
# Environment: VARIANTS (default "base fast notify both"), ITER (5), DUR (10),
# NOTIFY_THREADS (3), NOTIFY_MIN (8), RT_PRIO (90), OUT (results/push_opt).

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "${SCRIPT_DIR}/../.." && pwd)"
DAEMON="${REPO}/agnocast_daemon/build/agnocast_daemon"
VARIANTS="${VARIANTS:-base fast notify both}"
ITER="${ITER:-5}"
DUR="${DUR:-10}"
NOTIFY_THREADS="${NOTIFY_THREADS:-3}"
NOTIFY_MIN="${NOTIFY_MIN:-8}"
RT_PRIO="${RT_PRIO:-90}"
OUT="${OUT:-${REPO}/results/push_opt}"

[[ -n "${ROS_DISTRO:-}" ]] || { echo "ROS is not sourced: source /opt/ros/humble/setup.bash" >&2; exit 1; }
[[ -x "${DAEMON}" ]] || { echo "build the daemon first: make -C ${REPO}/agnocast_daemon" >&2; exit 1; }
sudo -v

WRAP_DIR="$(mktemp -d /tmp/agnocast_push_variants.XXXXXX)"
chmod 755 "${WRAP_DIR}"
trap 'rm -rf "${WRAP_DIR}"' EXIT

make_wrapper() {
  local name="$1" fast="$2" threads="$3"
  cat >"${WRAP_DIR}/${name}" <<EOF
#!/bin/sh
export AGNOCAST_DAEMON_FAST_PUSH=${fast}
export AGNOCAST_DAEMON_NOTIFY_THREADS=${threads}
export AGNOCAST_DAEMON_NOTIFY_MIN=${NOTIFY_MIN}
exec "${DAEMON}" "\$@"
EOF
  chmod 755 "${WRAP_DIR}/${name}"
}
make_wrapper base 0 0
make_wrapper fast 1 0
make_wrapper notify 0 "${NOTIFY_THREADS}"
make_wrapper both 1 "${NOTIFY_THREADS}"

mkdir -p "${OUT}"
{
  echo "date: $(date -Is)"
  echo "commit: $(git -C "${REPO}" rev-parse --short HEAD) (dirty: $(git -C "${REPO}" status --porcelain | wc -l) files)"
  echo "iter=${ITER} dur=${DUR} notify_threads=${NOTIFY_THREADS} notify_min=${NOTIFY_MIN} rt_prio=${RT_PRIO}"
} >"${OUT}/meta.txt"

for v in ${VARIANTS}; do
  echo "==== variant ${v} ===="
  AGNOCAST_DAEMON_BIN="${WRAP_DIR}/${v}" bash "${SCRIPT_DIR}/run_sweeps.bash" \
    --backend daemon --sweeps b --daemon-rt-priority "${RT_PRIO}" \
    --iterations "${ITER}" --duration "${DUR}" --warmup 2 \
    --output-dir "${OUT}/${v}" 2>&1 | tee "${OUT}/${v}.log"
  sudo -n pkill -TERM -x agnocast_daemon 2>/dev/null || true
done

echo "done. compare with: python3 ${SCRIPT_DIR}/compare_push_variants.py ${OUT}"
