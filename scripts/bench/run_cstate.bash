#!/usr/bin/env bash
set -euo pipefail
#
# How much do CPU idle states (C-states) cost the e2e latency, and which way
# of limiting them buys it back? Runs the subscriber fan-out cases with every
# benchmark process pinned to the RT CPUs (--rt-cpus, default 0-3) under:
#
#   on       C-states as the machine has them
#   off_all  every CPU kept in POLL (/dev/cpu_dma_latency held at 0)
#   c1_all   every CPU allowed down to C1 (/dev/cpu_dma_latency held at 2 us,
#            C1's exit latency here)
#   off_rt   only the RT CPUs kept in POLL (their pm_qos_resume_latency_us
#            set to 1 us); the other CPUs sleep as deep as they like
#   c1_rt    only the RT CPUs limited to C1 (pm_qos_resume_latency_us 2 us)
#
#   sudo -v && scripts/bench/run_cstate.bash [--rt-cpus 0-3] [--output-dir DIR]
#
# Run it after `sudo bash scripts/bench/prep_repro_env.sh --no-cstate` to pin
# the frequency and disable Turbo without its own C-state lock, and restore with
# `sudo bash scripts/bench/prep_repro_env.sh --restore` afterwards.
#
# Cases (1 topic, 1 publisher process, 100 Hz, S subscribers each in its own
# process): s4 s8 s16 s32. Per run, <case dir>/cpuidle.txt has how often each
# CPU entered each idle state, and <case dir>/energy.txt the package power
# (RAPL) averaged over the run. Needs root.
#
# Results: <output-dir>/<mode>/<case>/iter_<n>/; compare with
#   python3 scripts/bench/compare_notify_parallel.py <output-dir>

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.bash
source "${SCRIPT_DIR}/common.bash"

OUTPUT_DIR="${BENCH_ROOT}/results/cstate_percore"
ITERATIONS=3
DURATION=10
WARMUP=2
DAEMON_RT=90
RT_CPUS="0-3"
CASES="s4 s8 s16 s32"
MODES="on off_all c1_all off_rt c1_rt"
C1_US=2

while [[ $# -gt 0 ]]; do
  case "$1" in
  --output-dir) OUTPUT_DIR="$2"; shift 2 ;;
  --iterations) ITERATIONS="$2"; shift 2 ;;
  --duration) DURATION="$2"; shift 2 ;;
  --warmup) WARMUP="$2"; shift 2 ;;
  --rt-cpus) RT_CPUS="$2"; shift 2 ;;
  --cases) CASES="$2"; shift 2 ;;
  --modes) MODES="$2"; shift 2 ;;
  -h | --help) sed -n '3,28p' "${BASH_SOURCE[0]}"; exit 0 ;;
  *) die "unknown option: $1" ;;
  esac
done

sudo -n true 2>/dev/null || sudo -v || die "sudo is required"

# CPUs of a list such as "0-3,6"
expand_cpus() {
  local part out=()
  IFS=',' read -ra parts <<<"$1"
  for part in "${parts[@]}"; do
    if [[ "${part}" == *-* ]]; then
      out+=($(seq "${part%-*}" "${part#*-}"))
    else
      out+=("${part}")
    fi
  done
  echo "${out[@]}"
}
RT_CPU_LIST=$(expand_cpus "${RT_CPUS}")
ALL_CPU_LIST=$(ls -d /sys/devices/system/cpu/cpu[0-9]* | sed 's/.*cpu//' | sort -n | tr '\n' ' ')

if pgrep -f agnocast_bench_dma_holder >/dev/null 2>&1; then
  die "prep_repro_env.sh holds /dev/cpu_dma_latency; re-run it with --no-cstate"
fi

# --- C-state limits ----------------------------------------------------------

HOLDER_PID=""
hold_dma_latency() {
  # The request lasts as long as the file stays open.
  sudo python3 -c '
import os, struct, sys, time
fd = os.open("/dev/cpu_dma_latency", os.O_RDWR)
os.write(fd, struct.pack("i", int(sys.argv[1])))
time.sleep(1e9)' "$1" &
  HOLDER_PID=$!
  sleep 1
}

declare -A ORIG_QOS
set_rt_qos() {
  local c f
  for c in ${RT_CPU_LIST}; do
    f=/sys/devices/system/cpu/cpu${c}/power/pm_qos_resume_latency_us
    [[ -n "${ORIG_QOS[${c}]:-}" ]] || ORIG_QOS[${c}]=$(cat "${f}")
    echo "$1" | sudo tee "${f}" >/dev/null
  done
}

release_limits() {
  if [[ -n "${HOLDER_PID}" ]]; then
    sudo pkill -TERM -P "${HOLDER_PID}" 2>/dev/null || true
    sudo kill -TERM "${HOLDER_PID}" 2>/dev/null || true
    wait "${HOLDER_PID}" 2>/dev/null || true
    HOLDER_PID=""
  fi
  local c
  for c in "${!ORIG_QOS[@]}"; do
    echo "${ORIG_QOS[${c}]}" | sudo tee \
      /sys/devices/system/cpu/cpu"${c}"/power/pm_qos_resume_latency_us >/dev/null
  done
  ORIG_QOS=()
}
trap release_limits EXIT

apply_mode() {
  case "$1" in
  on) ;;
  off_all) hold_dma_latency 0 ;;
  c1_all) hold_dma_latency "${C1_US}" ;;
  off_rt) set_rt_qos 1 ;;
  c1_rt) set_rt_qos "${C1_US}" ;;
  *) die "unknown mode $1" ;;
  esac
}

# --- What happened during a run ----------------------------------------------

# "<cpu> <state name> <entries>" for every CPU and idle state
idle_usage() {
  local c d
  for c in ${ALL_CPU_LIST}; do
    for d in /sys/devices/system/cpu/cpu"${c}"/cpuidle/state*; do
      echo "${c} $(cat "${d}/name") $(cat "${d}/usage")"
    done
  done
}

RAPL=/sys/class/powercap/intel-rapl:0
energy_uj() { sudo cat "${RAPL}/energy_uj" 2>/dev/null || echo 0; }

write_idle_table() {
  # before, after -> one row per CPU, one column per state (entries in the run)
  python3 - "$1" "$2" "${RT_CPU_LIST}" <<'EOF'
import sys
def parse(s):
    d = {}
    for line in s.strip().splitlines():
        c, n, u = line.split()
        d[(int(c), n)] = int(u)
    return d
b, a = parse(sys.argv[1]), parse(sys.argv[2])
rt = {int(x) for x in sys.argv[3].split()}
names = list(dict.fromkeys(n for _, n in a))
print("cpu  " + " ".join(f"{n:>8s}" for n in names))
for c in sorted({c for c, _ in a}):
    tag = "rt" if c in rt else "  "
    print(f"{c:<2d}{tag} " + " ".join(f"{a[(c, n)] - b.get((c, n), 0):8d}" for n in names))
EOF
}

# --- Main loop ---------------------------------------------------------------

mkdir -p "${OUTPUT_DIR}"
{
  echo "date: $(date -Iseconds)"
  echo "commit: $(git -C "${BENCH_ROOT}" rev-parse --short HEAD) (+ working tree)"
  echo "daemon_rt=${DAEMON_RT} iterations=${ITERATIONS} duration=${DURATION} warmup=${WARMUP}"
  echo "rt cpus: ${RT_CPUS} (every benchmark process pinned there)"
  echo "host: $(nproc) CPUs, $(uname -r), $(lscpu | sed -n 's/^Model name: *//p')"
  echo "cpuidle: $(cat /sys/devices/system/cpu/cpuidle/current_driver) / $(cat /sys/devices/system/cpu/cpuidle/current_governor_ro 2>/dev/null || true)"
  echo "idle states (exit latency us): $(for d in /sys/devices/system/cpu/cpu0/cpuidle/state*; do printf '%s=%s ' "$(cat "$d/name")" "$(cat "$d/latency")"; done)"
  echo "cpufreq: governor $(cat /sys/devices/system/cpu/cpufreq/policy0/scaling_governor 2>/dev/null || echo n/a)," \
    "min/max $(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_min_freq 2>/dev/null)/$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_max_freq 2>/dev/null) kHz," \
    "no_turbo $(cat /sys/devices/system/cpu/intel_pstate/no_turbo 2>/dev/null || echo n/a)"
} >"${OUTPUT_DIR}/run_info.txt"
cat "${OUTPUT_DIR}/run_info.txt"

# Interleave the modes per case so that slow drift of the machine hits all.
for c in ${CASES}; do
  for m in ${MODES}; do
    echo "=== ${c} / ${m} ==="
    d="${OUTPUT_DIR}/${m}/${c}"
    mkdir -p "${d}"
    apply_mode "${m}"
    before=$(idle_usage)
    e0=$(energy_uj)
    t0=$(date +%s%N)
    taskset -c "${RT_CPUS}" "${SCRIPT_DIR}/run_bench.bash" --backend daemon \
      --daemon-rt-priority "${DAEMON_RT}" --rate-hz 100 \
      --duration "${DURATION}" --warmup "${WARMUP}" --iterations "${ITERATIONS}" \
      --num-topics 1 --num-subscribers "${c#s}" --output-dir "${d}"
    t1=$(date +%s%N)
    e1=$(energy_uj)
    after=$(idle_usage)
    release_limits
    write_idle_table "${before}" "${after}" >"${d}/cpuidle.txt"
    max=$(sudo cat "${RAPL}/max_energy_range_uj" 2>/dev/null || echo 0)
    python3 -c "
e0, e1, mx, dt = $e0, $e1, $max, ($t1 - $t0) / 1e9
de = e1 - e0 if e1 >= e0 else e1 + mx - e0
print(f'package_watts {de / 1e6 / dt:.2f}' if e0 else 'package_watts n/a')
print(f'seconds {dt:.1f}')" >"${d}/energy.txt"
    echo "  $(head -1 "${d}/energy.txt"); idle-state entries during the run:"
    sed 's/^/    /' "${d}/cpuidle.txt"
  done
done

python3 "${SCRIPT_DIR}/compare_notify_parallel.py" "${OUTPUT_DIR}" | tee "${OUTPUT_DIR}/compare.txt"
