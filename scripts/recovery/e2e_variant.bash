#!/bin/bash
# Daemon restart under a tight-loop publisher and NSUB subscribers that hold
# their latest message, for one recovery variant (DAEMON=<binary>).
#   KILL_AT/OUTAGE      kill time and downtime (random kill)
#   FAULT_POINT/_HIT    let the first daemon kill itself at a fault point
#   CORRUPT_HIT=<n>     inject a corrupted reference at publish n and check
#                       references (the daemon aborts); restart up to 3 times
set -u
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
OUT=${1:?out dir}
DAEMON=${DAEMON:?daemon binary}
KILL_AT=${KILL_AT:-1.5}
OUTAGE=${OUTAGE:-0.3}
DEPTH=${DEPTH:-10}
NSUB=${NSUB:-2}
rm -rf "$OUT"; mkdir -p "$OUT/sync"
export AGNOCAST_DAEMON_STATE_PATH="$OUT/state"
export AGNOCAST_DAEMON_REGION_PATH="/dev/shm/agnocast_eval.a"
export AGNOCAST_DAEMON_LOG_PATH="/dev/shm/agnocast_eval.b"
rm -f /dev/shm/agnocast_eval.a /dev/shm/agnocast_eval.b
set +u; source /opt/ros/humble/setup.bash; source $ROOT/ws/daemon/install/setup.bash; set -u
I=$ROOT/ws/daemon/install
# RT_PRIORITY=<n> / DAEMON_RT_PRIORITY=<n>: clients / daemon at SCHED_FIFO n,
# entered with chrt, so the caller's RLIMIT_RTPRIO must allow n (raise it once
# with "sudo prlimit --pid $$ --rtprio=99:99" in the calling shell).
CRT=""; DRT=""
[[ "${RT_PRIORITY:-0}" -gt 0 ]] && CRT="chrt -f $RT_PRIORITY"
[[ "${DAEMON_RT_PRIORITY:-0}" -gt 0 ]] && DRT="chrt -f $DAEMON_RT_PRIORITY"
HEAP=$I/agnocastlib/lib/libagnocast_heaphook.so
PUB=$I/agnocast_consistency/lib/agnocast_consistency/consistency_publisher
SUB=$I/agnocast_consistency/lib/agnocast_consistency/consistency_subscriber
run() { exec $CRT env LD_PRELOAD="$HEAP" AGNOCAST_BRIDGE_MODE=off AGNOCAST_NO_DISCOVERY_AGENT=1 "$@"; }
check_env=()
if [[ -n "${CORRUPT_HIT:-}" ]]; then
  check_env=(AGNOCAST_DAEMON_CHECK=1)
  $DRT env "${check_env[@]}" AGNOCAST_DAEMON_FAULT_POINT=corrupt_reference AGNOCAST_DAEMON_FAULT_HIT=$CORRUPT_HIT \
    "$DAEMON" > "$OUT/daemon1.log" 2>&1 &
else
  $DRT env ${FAULT_POINT:+AGNOCAST_DAEMON_FAULT_POINT=$FAULT_POINT AGNOCAST_DAEMON_FAULT_HIT=${FAULT_HIT:-1}} \
    "$DAEMON" > "$OUT/daemon1.log" 2>&1 &
fi
D1=$!
for _ in $(seq 50); do [[ -S /tmp/agnocast_daemon.sock ]] && break; sleep 0.1; done
run "$PUB" --ros-args -p topic:=/hold -p qos_depth:=$DEPTH -p status_file:="$OUT/pub.status" \
  -p sync_dir:="$OUT/sync" > "$OUT/pub.log" 2>&1 & P=$!
SUBS=()
for i in $(seq 0 $((NSUB - 1))); do
  CONSISTENCY_SUB_INDEX=$i run "$SUB" --ros-args -p topic:=/hold -p role:=holder -p qos_depth:=$DEPTH \
    -p subscriber_index:=$i -p sync_dir:="$OUT/sync" > "$OUT/sub$i.log" 2>&1 &
  SUBS+=($!)
done
for _ in $(seq 200); do [[ $(ls "$OUT"/sync/*.ready 2>/dev/null | wc -l) -ge $((NSUB + 1)) ]] && break; sleep 0.1; done
# EXTRA_PUB_PROCS=<n>: n more tight-loop publisher processes on topics of
# their own, so publishes of different topics reach the daemon at once.
for i in $(seq 0 $((${EXTRA_PUB_PROCS:-0} - 1))); do
  mkdir -p "$OUT/extra/sync"; touch "$OUT/extra/sync/START"
  run "$PUB" --ros-args -p topic:=/hold_p$i -p qos_depth:=$DEPTH -p sync_dir:="$OUT/extra/sync" \
    > "$OUT/extra/p$i.log" 2>&1 &
done
touch "$OUT/sync/START"
# What every thread runs at, to check the RT settings took effect.
for p in $D1 $P "${SUBS[@]}"; do ps -L -o pid=,tid=,cls=,rtprio=,comm= -p $p 2>/dev/null; done > "$OUT/sched.txt"
if [[ -n "${FAULT_POINT:-}${CORRUPT_HIT:-}" ]]; then
  wait $D1 2>/dev/null
else
  sleep "$KILL_AT"; kill -9 $D1; wait $D1 2>/dev/null
fi
crashes=0
D2=""
for attempt in 1 2 3; do
  sleep "$OUTAGE"
  $DRT env "${check_env[@]}" "$DAEMON" > "$OUT/daemon2_$attempt.log" 2>&1 & D2=$!
  sleep 1.5
  if kill -0 $D2 2>/dev/null; then break; fi
  wait $D2 2>/dev/null; crashes=$((crashes + 1)); D2=""
done
if [[ -n "$D2" ]]; then
  # Holders act on DROP only once SNAP has stopped their executor; without it
  # they keep their latest message, and each one lagging behind the depth
  # window would count as outstanding.
  touch "$OUT/sync/SNAP"
  for _ in $(seq 100); do [[ $(ls "$OUT"/sync/sub_*.paused 2>/dev/null | wc -l) -ge $NSUB ]] && break; sleep 0.05; done
  touch "$OUT/sync/DROP"
  for _ in $(seq 100); do [[ $(ls "$OUT"/sync/sub_*.dropped 2>/dev/null | wc -l) -ge $NSUB ]] && break; sleep 0.05; done
  sleep 0.5
  touch "$OUT/sync/FLUSH"
  for _ in $(seq 100); do [[ -f "$OUT/sync/pub.flushed" ]] && break; sleep 0.05; done
fi
alive=0; for p in $P "${SUBS[@]}"; do kill -0 $p 2>/dev/null && alive=$((alive+1)); done
touch "$OUT/sync/PAUSE"; sleep 0.2
kill -INT $P "${SUBS[@]}" 2>/dev/null; sleep 0.5; kill -9 $P "${SUBS[@]}" 2>/dev/null
[[ -n "$D2" ]] && { kill -TERM $D2; wait $D2 2>/dev/null; }
pkill -9 -x consistency_pub 2>/dev/null; pkill -9 -x consistency_sub 2>/dev/null
L=$(ls -t "$OUT"/daemon2_*.log 2>/dev/null | head -1)
refs=$(grep -o "[0-9]* references" "$L" | grep -o "^[0-9]*")
rej=$(grep -o "[0-9]* rejected" "$L" | grep -o "^[0-9]*")
dedup=$(grep -c "repeated publish" "$L")
grace=$(grep -o "recovery done in [0-9.]*" "$L" | grep -o "[0-9.]*$")
load=$(grep -o "loaded the persisted metadata in [0-9.]*" "$L" | grep -o "[0-9.]*$")
outstanding=$(awk '{print $3}' "$OUT/pub.status" 2>/dev/null)
ok=OK
[[ -n "$D2" && "$alive" == $((NSUB + 1)) && "${rej:-0}" == 0 && "${outstanding:-999}" -le $((DEPTH + 1)) ]] || ok=NG
echo "alive=$alive/$((NSUB + 1)) crashes_after_restart=$crashes refs=${refs:-} rejected=${rej:-} dedup=$dedup outstanding=${outstanding:-} grace_ms=${grace:-} load_ms=${load:-} $ok"
