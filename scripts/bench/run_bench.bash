#!/usr/bin/env bash
set -euo pipefail
#
# Run one benchmark configuration against one backend.
#
#   scripts/run_bench.bash --backend kmod \
#     --num-topics 10 --num-subscribers 4 --rate-hz 100 \
#     --duration 10 --warmup 2 --iterations 5 --output-dir results/foo
#
# Launches one publisher process per topic (or, with --pub-threads, one process
# whose threads publish every topic) and one subscriber process per
# (topic, subscriber) pair, releases them all from a file barrier so that every
# process starts measuring at the same instant, and writes per-process CSVs plus
# a per-iteration summary under <output-dir>/iter_<n>/.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.bash
source "${SCRIPT_DIR}/common.bash"

BACKEND=""
NUM_TOPICS=10
NUM_SUBSCRIBERS=4
RATE_HZ=100
DURATION=10
WARMUP=2 # paper §VII-A; membership settles before measurement starts
QOS_DEPTH=10
ITERATIONS=5
OUTPUT_DIR=""
TOPIC_PREFIX="/bench/topic"
USE_RT=true
PUB_KEEP_ALIVE=3
# 0 = M0 (daemon stays SCHED_OTHER). N > 0 launches the daemon with
# `chrt -f N` so worker threads inherit SCHED_FIFO N (M1).
DAEMON_RT_PRIORITY=0
# --pub-threads: one publisher process, one thread per topic, ticking together.
PUB_THREADS=false
PUB_HIGH_PRIO_THREAD=-1
PUB_HIGH_PRIO=0
# Extra environment for every client (sudo drops the caller's), e.g.
# "AGNOCAST_DAEMON_CONN_PER_THREAD=1".
CLIENT_ENV=""
# Extra environment for the daemon, e.g. "AGNOCAST_DAEMON_FAST_PUSH=1".
DAEMON_ENV=""
# --pub-shared-topic: with --pub-threads, every thread publishes on topic 0
# (they contend for its lock); subscribers subscribe to topic 0 only.
PUB_SHARED_TOPIC=false
# --cpus LIST: the daemon, every client and the hog run on these CPUs (taskset).
CPUS=""
# --daemon-cpus LIST / --client-cpus LIST: pin the daemon and the clients
# separately (each overrides --cpus for its side).
DAEMON_CPUS=""
CLIENT_CPUS=""
# --sub-rt-priority N: subscribers at SCHED_FIFO N instead of 80.
SUB_RT_PRIORITY=80
# --hog PRIO:PERIOD_US:BUSY_US: a periodic CPU load (rt_hog.c) at SCHED_FIFO
# PRIO on --cpus during warmup and measurement; its lateness goes to hog.csv.
HOG=""

while [[ $# -gt 0 ]]; do
  case "$1" in
  --backend) BACKEND="$2"; shift 2 ;;
  --num-topics) NUM_TOPICS="$2"; shift 2 ;;
  --num-subscribers) NUM_SUBSCRIBERS="$2"; shift 2 ;;
  --rate-hz) RATE_HZ="$2"; shift 2 ;;
  --duration) DURATION="$2"; shift 2 ;;
  --warmup) WARMUP="$2"; shift 2 ;;
  --qos-depth) QOS_DEPTH="$2"; shift 2 ;;
  --iterations) ITERATIONS="$2"; shift 2 ;;
  --output-dir) OUTPUT_DIR="$2"; shift 2 ;;
  --topic-prefix) TOPIC_PREFIX="$2"; shift 2 ;;
  --daemon-rt-priority) DAEMON_RT_PRIORITY="$2"; shift 2 ;;
  --no-rt) USE_RT=false; shift ;;
  --pub-threads) PUB_THREADS=true; shift ;;
  --pub-high-prio-thread) PUB_HIGH_PRIO_THREAD="$2"; shift 2 ;;
  --pub-high-prio) PUB_HIGH_PRIO="$2"; shift 2 ;;
  --client-env) CLIENT_ENV="$2"; shift 2 ;;
  --daemon-env) DAEMON_ENV="$2"; shift 2 ;;
  --pub-shared-topic) PUB_SHARED_TOPIC=true; shift ;;
  --cpus) CPUS="$2"; shift 2 ;;
  --daemon-cpus) DAEMON_CPUS="$2"; shift 2 ;;
  --client-cpus) CLIENT_CPUS="$2"; shift 2 ;;
  --sub-rt-priority) SUB_RT_PRIORITY="$2"; shift 2 ;;
  --hog) HOG="$2"; shift 2 ;;
  -h | --help) sed -n '3,14p' "${BASH_SOURCE[0]}"; exit 0 ;;
  *) die "unknown option: $1" ;;
  esac
done

[[ -n "${BACKEND}" ]] || die "--backend kmod|daemon is required"
validate_backend "${BACKEND}"
OUTPUT_DIR="${OUTPUT_DIR:-${BENCH_ROOT}/results/${BACKEND}}"

source_backend_ws "${BACKEND}"
BENCH_LD_LIBRARY_PATH="${LD_LIBRARY_PATH:-}"

PUB_BIN="$(pub_bin "${BACKEND}")"
SUB_BIN="$(sub_bin "${BACKEND}")"
HEAPHOOK_LIB="$(heaphook_lib "${BACKEND}")"
SUB_TOPICS=${NUM_TOPICS}
if [[ "${PUB_SHARED_TOPIC}" == "true" ]]; then
  [[ "${PUB_THREADS}" == "true" ]] || die "--pub-shared-topic needs --pub-threads"
  SUB_TOPICS=1
fi
NUM_SUB_PROCS=$((SUB_TOPICS * NUM_SUBSCRIBERS))
CPU_PREFIX=""
[[ -n "${CPUS}" ]] && CPU_PREFIX="taskset -c ${CPUS}"
DAEMON_CPU_PREFIX="${CPU_PREFIX}"
[[ -n "${DAEMON_CPUS}" ]] && DAEMON_CPU_PREFIX="taskset -c ${DAEMON_CPUS}"
[[ -n "${CLIENT_CPUS}" ]] && CPU_PREFIX="taskset -c ${CLIENT_CPUS}"
HOG_BIN=""
if [[ -n "${HOG}" ]]; then
  [[ -n "${CPUS}" ]] || die "--hog needs --cpus"
  IFS=':' read -r HOG_PRIO HOG_PERIOD_US HOG_BUSY_US <<<"${HOG}"
  HOG_BIN="${BENCH_ROOT}/ws/rt_hog"
  mkdir -p "$(dirname "${HOG_BIN}")"
  cc -O2 -Wall -o "${HOG_BIN}" "${SCRIPT_DIR}/rt_hog.c" || die "cannot build rt_hog"
fi

# --- Privileges --------------------------------------------------------------
#
# RT mode needs root (chrt, sysctl); --no-rt mode is designed to need nothing,
# so a smoke test works on a machine without passwordless sudo. SUDO is empty in
# that case and the privileged steps below degrade to warnings.

SUDO=""
if [[ "${USE_RT}" == "true" || $EUID -eq 0 ]]; then
  SUDO="sudo"
  sudo -n true 2>/dev/null || {
    echo "This run needs root (RT scheduling, sysctl, cleanup). Prompting for sudo..."
    sudo -v || die "sudo is required; re-run with --no-rt to measure without RT scheduling"
  }
fi

# --- RT scheduling -----------------------------------------------------------
#
# Without SCHED_FIFO, CFS scheduling noise dominates tail latency at high topic
# counts and hides the backend's own scalability. chrt is applied at launch so
# the binary inherits the policy; the in-binary self-promotion after the barrier
# then becomes a no-op.

RT_PREFIX=""
RT_ENV=""
ORIGINAL_RT_RUNTIME=""
if [[ "${USE_RT}" == "true" ]]; then
  RT_PREFIX="sudo chrt -f 80"
  RT_ENV="AGNOCAST_BENCH_RT_PRIORITY=80"
  DAEMON_STOP_PREFIX="sudo"
  if [[ "${DAEMON_RT_PRIORITY}" -gt 0 ]]; then
    DAEMON_LAUNCH_PREFIX="sudo chrt -f ${DAEMON_RT_PRIORITY}"
  else
    DAEMON_LAUNCH_PREFIX="sudo"
  fi

  # Linux reserves 5% of each second for non-RT tasks by default. That shows up
  # as a ~50 ms spike on every tail-latency plot — an artifact of kernel policy
  # rather than of either backend. 999500us/1000000us leaves 500us of relief,
  # enough for the orchestration shell without distorting the measurement.
  ORIGINAL_RT_RUNTIME=$(cat /proc/sys/kernel/sched_rt_runtime_us)
  if [[ "${ORIGINAL_RT_RUNTIME}" -ne 999500 ]]; then
    sudo sysctl -w kernel.sched_rt_runtime_us=999500 >/dev/null
  fi
elif [[ "${DAEMON_RT_PRIORITY}" -gt 0 ]]; then
  DAEMON_STOP_PREFIX="sudo"
  DAEMON_LAUNCH_PREFIX="sudo chrt -f ${DAEMON_RT_PRIORITY}"
fi

# sudo drops the caller's environment, so the daemon gets its own through env.
if [[ -n "${DAEMON_ENV}" ]]; then
  DAEMON_LAUNCH_PREFIX="${DAEMON_LAUNCH_PREFIX:-} env ${DAEMON_ENV}"
fi
if [[ -n "${DAEMON_CPU_PREFIX}" ]]; then
  DAEMON_LAUNCH_PREFIX="${DAEMON_LAUNCH_PREFIX:-} ${DAEMON_CPU_PREFIX}"
fi
SUB_RT_PREFIX="${RT_PREFIX}"
SUB_RT_ENV="${RT_ENV}"
if [[ "${USE_RT}" == "true" && "${SUB_RT_PRIORITY}" != "80" ]]; then
  SUB_RT_PREFIX="sudo chrt -f ${SUB_RT_PRIORITY}"
  # The subscriber re-applies this priority to its executor thread just before
  # spinning, so it must match the chrt one, or the callback runs at 80.
  SUB_RT_ENV="AGNOCAST_BENCH_RT_PRIORITY=${SUB_RT_PRIORITY}"
fi

cleanup() {
  stop_daemon
  if [[ -n "${ORIGINAL_RT_RUNTIME}" ]]; then
    sudo sysctl -w kernel.sched_rt_runtime_us="${ORIGINAL_RT_RUNTIME}" >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

# --- System limits -----------------------------------------------------------
#
# Each subscriber process owns one POSIX message queue for receive notification.
# The bench nodes disable parameter services, which would otherwise add six more
# queues per process. The margin covers transient queues during teardown and any
# other Agnocast process on the machine.

REQUIRED_QUEUES=$((NUM_TOPICS * NUM_SUBSCRIBERS * 2 + NUM_TOPICS + 128))
CURRENT_QUEUES_MAX=$(cat /proc/sys/fs/mqueue/queues_max)
if [[ "${REQUIRED_QUEUES}" -gt "${CURRENT_QUEUES_MAX}" ]]; then
  if [[ -n "${SUDO}" ]]; then
    echo "Raising fs.mqueue.queues_max: ${CURRENT_QUEUES_MAX} -> ${REQUIRED_QUEUES}"
    ${SUDO} sysctl -w fs.mqueue.queues_max="${REQUIRED_QUEUES}" >/dev/null
  else
    die "fs.mqueue.queues_max is ${CURRENT_QUEUES_MAX}, this configuration needs ${REQUIRED_QUEUES}.
       Raise it first: sudo bash scripts/prep_repro_env.sh"
  fi
fi

echo "=== Agnocast benchmark: ${BACKEND} ($(backend_label "${BACKEND}")) ==="
echo "  Topics:      ${NUM_TOPICS}"
echo "  Subscribers: ${NUM_SUBSCRIBERS} per topic  (${NUM_SUB_PROCS} subscriber processes)"
[[ "${PUB_SHARED_TOPIC}" == "true" ]] && echo "  Shared topic: every publisher thread on topic 0"
[[ -n "${CPUS}" ]] && echo "  CPUs:        ${CPUS}"
[[ -n "${DAEMON_CPUS}" ]] && echo "  Daemon CPUs: ${DAEMON_CPUS}"
[[ -n "${CLIENT_CPUS}" ]] && echo "  Client CPUs: ${CLIENT_CPUS}"
[[ -n "${HOG}" ]] && echo "  Hog:         SCHED_FIFO ${HOG_PRIO}, ${HOG_BUSY_US} us every ${HOG_PERIOD_US} us"
echo "  Rate:        ${RATE_HZ} Hz"
echo "  Duration:    ${WARMUP}s warmup + ${DURATION}s measurement + ${PUB_KEEP_ALIVE}s keep-alive"
echo "  Iterations:  ${ITERATIONS}"
echo "  QoS depth:   ${QOS_DEPTH}"
echo "  RT sched:    ${USE_RT}"
echo "  Publishers:  $([[ "${PUB_THREADS}" == "true" ]] && echo "1 process, ${NUM_TOPICS} threads" || echo "1 process per topic")"
[[ -n "${CLIENT_ENV}" ]] && echo "  Client env:  ${CLIENT_ENV}"
[[ -n "${DAEMON_ENV}" ]] && echo "  Daemon env:  ${DAEMON_ENV}"
if [[ "${DAEMON_RT_PRIORITY}" -gt 0 ]]; then
  echo "  Daemon RT:   SCHED_FIFO ${DAEMON_RT_PRIORITY}"
else
  echo "  Daemon RT:   SCHED_OTHER (M0)"
fi
echo "  Output:      ${OUTPUT_DIR}"
echo ""

# --- Per-iteration state cleanup ---------------------------------------------

wait_for_clean_state() {
  # Kernel-module mode relies on a poll_for_unlink daemon (forked from the first
  # bench process) to release process_info entries and their mempool slots.
  # Killing it outright makes stale entries accumulate until the mempool is
  # exhausted, so wait for it to drain instead of using pkill as the first move.
  for _ in $(seq 1 60); do
    ${SUDO} pgrep -f '[b]ench_publisher|[b]ench_subscriber' >/dev/null 2>&1 || break
    sleep 0.5
  done
  # Only per-process entries ('agnocast@<pid>') are expected to drain.
  # /dev/shm/agnocast_type_registry is shared and long-lived, so matching a bare
  # 'agnocast*' here would never reach zero and would burn the full timeout on
  # every iteration.
  for _ in $(seq 1 60); do
    local shm mq
    shm=$(find /dev/shm -maxdepth 1 -name 'agnocast@*' 2>/dev/null | wc -l)
    mq=$(find /dev/mqueue -maxdepth 1 -name 'agnocast@*' 2>/dev/null | wc -l)
    [[ "${shm}" -eq 0 && "${mq}" -eq 0 ]] && break
    sleep 0.5
  done

  ${SUDO} pkill -9 -f '[b]ench_publisher|[b]ench_subscriber' 2>/dev/null || true
  sleep 1
  ${SUDO} rm -f /dev/shm/agnocast@* /dev/mqueue/agnocast@* \
    /dev/mqueue/agnocast_bridge_manager@* 2>/dev/null || true
}

# --- Main loop ---------------------------------------------------------------

for iter in $(seq 0 $((ITERATIONS - 1))); do
  echo "--- Iteration $((iter + 1))/${ITERATIONS} ---"

  ITER_DIR="${OUTPUT_DIR}/iter_${iter}"
  LOG_DIR="${ITER_DIR}/logs"
  SYNC_DIR="${ITER_DIR}/.sync"
  mkdir -p "${LOG_DIR}" "${SYNC_DIR}"

  wait_for_clean_state

  # A fresh daemon per iteration is the daemon-mode equivalent of the drained
  # kernel process table above.
  if [[ "${BACKEND}" == "daemon" ]]; then
    restart_daemon
  else
    require_backend kmod
  fi

  sync
  if [[ -n "${SUDO}" ]]; then
    ${SUDO} sh -c 'echo 3 > /proc/sys/vm/drop_caches' 2>/dev/null || true
  fi
  sleep 2

  BARRIER_START_NS=$(date +%s%N)

  # Logs go to per-process files: thousands of processes writing to one PTY
  # would block on a full terminal buffer and stall RT threads.
  PUB_PIDS=()
  PUB_PROCS=${NUM_TOPICS}
  PUB_EXTRA=()
  if [[ "${PUB_THREADS}" == "true" ]]; then
    PUB_PROCS=1
    PUB_EXTRA=(-p num_threads:="${NUM_TOPICS}" -p high_priority_thread:="${PUB_HIGH_PRIO_THREAD}"
      -p high_priority:="${PUB_HIGH_PRIO}" -p shared_topic:="${PUB_SHARED_TOPIC}")
  fi
  for topic_idx in $(seq 0 $((PUB_PROCS - 1))); do
    # shellcheck disable=SC2086
    ${RT_PREFIX} ${CPU_PREFIX} env LD_LIBRARY_PATH="${BENCH_LD_LIBRARY_PATH}" LD_PRELOAD="${HEAPHOOK_LIB}" AGNOCAST_BRIDGE_MODE=off \
      AGNOCAST_NO_DISCOVERY_AGENT=1 ${RT_ENV} ${CLIENT_ENV} \
      "${PUB_BIN}" --ros-args \
      -p topic_prefix:="${TOPIC_PREFIX}" \
      -p topic_index:="${topic_idx}" "${PUB_EXTRA[@]}" \
      -p rate_hz:="${RATE_HZ}.0" \
      -p duration_sec:="${DURATION}.0" \
      -p warmup_sec:="${WARMUP}.0" \
      -p keep_alive_sec:="${PUB_KEEP_ALIVE}.0" \
      -p qos_depth:="${QOS_DEPTH}" \
      -p output_dir:="${ITER_DIR}" \
      -p sync_dir:="${SYNC_DIR}" \
      >"${LOG_DIR}/pub_${topic_idx}.log" 2>&1 &
    PUB_PIDS+=($!)
  done

  echo "  Waiting for ${PUB_PROCS} publisher processes..."
  for _ in $(seq 1 6000); do
    [[ "$(find "${SYNC_DIR}" -name 'pub_*.ready' | wc -l)" -ge "${PUB_PROCS}" ]] && break
    sleep 0.05
  done
  ready=$(find "${SYNC_DIR}" -name 'pub_*.ready' | wc -l)
  [[ "${ready}" -ge "${PUB_PROCS}" ]] ||
    die "only ${ready}/${PUB_PROCS} publishers became ready (see ${LOG_DIR})"

  # Subscribers start only after every publisher has registered its topic.
  SUB_PIDS=()
  for sub_idx in $(seq 0 $((NUM_SUBSCRIBERS - 1))); do
    for topic_idx in $(seq 0 $((SUB_TOPICS - 1))); do
      # shellcheck disable=SC2086
      ${SUB_RT_PREFIX} ${CPU_PREFIX} env LD_LIBRARY_PATH="${BENCH_LD_LIBRARY_PATH}" LD_PRELOAD="${HEAPHOOK_LIB}" AGNOCAST_BRIDGE_MODE=off \
      AGNOCAST_NO_DISCOVERY_AGENT=1 ${SUB_RT_ENV} ${CLIENT_ENV} \
        "${SUB_BIN}" --ros-args \
        -p topic_prefix:="${TOPIC_PREFIX}" \
        -p topic_index:="${topic_idx}" \
        -p subscriber_index:="${sub_idx}" \
        -p rate_hz:="${RATE_HZ}.0" \
        -p duration_sec:="${DURATION}.0" \
        -p warmup_sec:="${WARMUP}.0" \
        -p keep_alive_sec:="${PUB_KEEP_ALIVE}.0" \
        -p qos_depth:="${QOS_DEPTH}" \
        -p output_dir:="${ITER_DIR}" \
        -p sync_dir:="${SYNC_DIR}" \
        >"${LOG_DIR}/sub_${sub_idx}_topic_${topic_idx}.log" 2>&1 &
      SUB_PIDS+=($!)
    done
  done

  echo "  Waiting for ${NUM_SUB_PROCS} subscribers..."
  for _ in $(seq 1 6000); do
    [[ "$(find "${SYNC_DIR}" -name 'sub_*.ready' | wc -l)" -ge "${NUM_SUB_PROCS}" ]] && break
    sleep 0.05
  done
  ready=$(find "${SYNC_DIR}" -name 'sub_*.ready' | wc -l)
  [[ "${ready}" -ge "${NUM_SUB_PROCS}" ]] ||
    die "only ${ready}/${NUM_SUB_PROCS} subscribers became ready (see ${LOG_DIR})"

  touch "${SYNC_DIR}/START"
  echo "  Barrier released after $((($(date +%s%N) - BARRIER_START_NS) / 1000000)) ms."

  HOG_PID=""
  if [[ -n "${HOG_BIN}" ]]; then
    # shellcheck disable=SC2086
    sudo chrt -f "${HOG_PRIO}" ${CPU_PREFIX} "${HOG_BIN}" "${HOG_PERIOD_US}" "${HOG_BUSY_US}" \
      "$((WARMUP + DURATION))" "${ITER_DIR}/hog.csv" >"${LOG_DIR}/hog.log" 2>&1 &
    HOG_PID=$!
  fi

  for pid in "${PUB_PIDS[@]}" "${SUB_PIDS[@]}" ${HOG_PID}; do
    wait "${pid}" 2>/dev/null || true
  done

  python3 "${SCRIPT_DIR}/summarize.py" --iter-dir "${ITER_DIR}" --iteration "${iter}" \
    --duration "${DURATION}" --backend "${BACKEND}"
  echo "  Summary: ${ITER_DIR}/summary.csv"
done

echo ""
echo "=== Done. Results in ${OUTPUT_DIR} ==="
