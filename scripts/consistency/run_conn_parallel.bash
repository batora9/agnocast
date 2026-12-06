#!/usr/bin/env bash
set -uo pipefail
#
# Metadata consistency of serial against per-thread connections
# (AGNOCAST_DAEMON_CONN_PER_THREAD=1). Needs no root.
#
#   scripts/consistency/run_conn_parallel.bash [--output-dir DIR] [--n N]
#
# Per mode:
#   crash     process crash (SIGKILL) of a subscriber and of a publisher, N each
#             (scripts/consistency/run_paper.bash: membership against a SIGINT
#             golden, leaks); the publisher runs 3 extra tight-loop threads, so
#             a killed one has publishes in flight on several threads
#   restart   daemon killed at a random time under a tight-loop publisher (also
#             with 3 extra threads) and 2 holders, N_RESTART trials
#             (e2e_variant.bash: survival, rejected reports, leaks)
#   fault     daemon killing itself between committing a publish and replying,
#             N_FAULT trials (same checks)
#   seq       daemon killed under a 4-thread publisher at 100 Hz with 2
#             subscribers per topic, N_SEQ trials (check_seqs.py: every message
#             of every topic once and in order)
# Results: <output-dir>/summary.csv

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "${HERE}/../.." && pwd)"
OUT="${ROOT}/results/conn_parallel_consistency"
N=20
N_RESTART=10
N_FAULT=5
N_SEQ=5
MODES="serial perthread"

while [[ $# -gt 0 ]]; do
  case "$1" in
  --output-dir) OUT="$2"; shift 2 ;;
  --n) N="$2"; shift 2 ;;
  --n-restart) N_RESTART="$2"; shift 2 ;;
  --n-fault) N_FAULT="$2"; shift 2 ;;
  --n-seq) N_SEQ="$2"; shift 2 ;;
  --modes) MODES="$2"; shift 2 ;;
  -h | --help) sed -n '3,22p' "${BASH_SOURCE[0]}"; exit 0 ;;
  *) echo "unknown option: $1" >&2; exit 1 ;;
  esac
done

mkdir -p "${OUT}"
SUMMARY="${OUT}/summary.csv"
echo "mode,kind,trial,param,result" >"${SUMMARY}"
DAEMON="${ROOT}/agnocast_daemon/build/agnocast_daemon"
rnd() { python3 -c "import random;print(round(random.uniform($1,$2),2))"; }

for m in ${MODES}; do
  if [[ "${m}" == "perthread" ]]; then
    export AGNOCAST_DAEMON_CONN_PER_THREAD=1
  else
    unset AGNOCAST_DAEMON_CONN_PER_THREAD
  fi
  export CONSISTENCY_PUB_EXTRA_THREADS=3

  echo "=== ${m}: process crash, N=${N} ==="
  "${HERE}/run_paper.bash" --backends daemon --n "${N}" --golden-repeats 2 \
    --output-dir "${OUT}/${m}/crash" >"${OUT}/${m}_crash.log" 2>&1
  python3 "${HERE}/summarize.py" "${OUT}/${m}/crash" | tail -n +2 | while IFS= read -r line; do
    echo "${m},crash,all,,\"${line}\"" >>"${SUMMARY}"
    echo "  ${line}"
  done

  echo "=== ${m}: daemon restart, ${N_RESTART} random kills ==="
  for i in $(seq 1 "${N_RESTART}"); do
    k=$(rnd 1 3)
    o=$(rnd 0.2 0.6)
    line=$(env DAEMON="${DAEMON}" KILL_AT="${k}" OUTAGE="${o}" timeout 90 \
      "${ROOT}/scripts/recovery/e2e_variant.bash" "${OUT}/${m}/restart_${i}" 2>&1 | tail -1)
    echo "${m},restart,${i},kill=${k}/outage=${o},\"${line}\"" >>"${SUMMARY}"
    echo "  ${i}: ${line}"
  done

  echo "=== ${m}: fault before the publish reply, ${N_FAULT} trials ==="
  for i in $(seq 1 "${N_FAULT}"); do
    h=$(python3 -c "import random;print(random.randint(2000,30000))")
    line=$(env DAEMON="${DAEMON}" FAULT_POINT=publish_before_reply FAULT_HIT="${h}" timeout 90 \
      "${ROOT}/scripts/recovery/e2e_variant.bash" "${OUT}/${m}/fault_${i}" 2>&1 | tail -1)
    echo "${m},fault,${i},hit=${h},\"${line}\"" >>"${SUMMARY}"
    echo "  ${i}: ${line}"
  done

  echo "=== ${m}: sequence check across a restart, 4 publisher threads, ${N_SEQ} trials ==="
  unset CONSISTENCY_PUB_EXTRA_THREADS
  for i in $(seq 1 "${N_SEQ}"); do
    k=$(rnd 1.5 4)
    o=$(rnd 0.2 0.8)
    d="${OUT}/${m}/seq_${i}"
    env DAEMON="${DAEMON}" PUB_THREADS=4 KILL_AT="${k}" OUTAGE="${o}" DURATION=6 timeout 90 \
      "${ROOT}/scripts/recovery/e2e_restart.bash" "${d}" >"${d}.log" 2>&1
    r=$(python3 "${ROOT}/scripts/recovery/check_seqs.py" "${d}/res" | tail -1)
    echo "${m},seq,${i},kill=${k}/outage=${o},\"${r}\"" >>"${SUMMARY}"
    echo "  ${i}: ${r}"
  done
done

echo ""
echo "=== summary (${SUMMARY}) ==="
python3 - "${SUMMARY}" <<'EOF'
import csv, sys
rows = list(csv.DictReader(open(sys.argv[1])))
for mode in dict.fromkeys(r["mode"] for r in rows):
    for kind in ("restart", "fault", "seq"):
        rs = [r for r in rows if r["mode"] == mode and r["kind"] == kind]
        if rs:
            ok = sum(1 for r in rs if r["result"].rstrip().endswith("OK"))
            print(f"{mode:9s} {kind:8s} {ok}/{len(rs)} OK")
    for r in rows:
        if r["mode"] == mode and r["kind"] == "crash":
            print(f"{mode:9s} crash    {r['result']}  (backend,role,n,membership_match,leak_count)")
EOF
