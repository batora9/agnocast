# Model checking the daemon restart recovery

`recovery_mc.py` is an explicit-state model checker for the recovery of
`agnocast_daemon` after it crashes (`agnocast_daemon/protocol.h`, "Daemon
restart recovery"). The daemon keeps its metadata on its heap and persists
only the pids of its clients; a restarted daemon rebuilds the metadata from
what the clients report. The script models one topic with one publisher and
two subscribers, enumerates every reachable state breadth first, and checks
the invariants in each. No tool beyond Python 3 is needed.

## Model

| Part | Modelled behaviour |
|---|---|
| Publisher | publishes into its own memory, at most one publish without a reply, records the address as pending before the request and the entry on the reply, frees an address only when a reply lists it and may then reuse it |
| Daemon | commits a publish, releases unreferenced entries beyond the depth, pushes into subscriber rings unless a subscriber is `ipc_pending`, drains release rings before a publish, serves receive requests; its reply can be lost |
| Push ring | a keep-last window: a push that would leave more than the depth unread drops the oldest unread entries and clears their references; a take and a drop are each one step, as the compare-and-swap on the ring's tail makes them |
| Subscribers | take pushed entries (held, receive position and newest-from-publisher recorded before use), release held entries into a ring (forgotten first), receive over a request when `ipc_pending` |
| Crash | the daemon's state and in-flight replies are lost; the rings (client memory) survive |
| Recovery | the restarted daemon waits for every live client's report and serves nothing else; a restoring subscriber drops its rings and becomes `ipc_pending`; after all reports, references are claimed, a pending address matching a subscriber's newest entry above the publisher's last answered id is taken as committed, and the repeated publish is answered from its entry |

## Invariants

| Name | Meaning |
|---|---|
| `MemSafe` | Every message a subscriber holds, or was pushed and has not taken, is still in the publisher's memory. |
| `NoDup` | No subscriber is handed one message twice. |
| `RightAnswer` | A repeated publish is answered with the entry of that message. |
| `RefAgree` | Outside a recovery, the daemon references every entry a subscriber holds. |
| `Window` | No push ring holds more than the depth unread. |

## Running

```bash
python3 recovery_mc.py --publishes 3 --crashes 1   # the protocol: no violation
python3 recovery_mc.py --publishes 3 --crashes 2
python3 recovery_mc.py --no-grace        # must violate (serve before all reported)
python3 recovery_mc.py --no-pending      # must violate (pending address not reported)
python3 recovery_mc.py --no-delivered    # must violate (newest delivery not reported)
python3 recovery_mc.py --no-id-bound     # must violate (an older message at a reused address)
python3 recovery_mc.py --publishes 4 --crashes 1 --depth 2 --addrs 3
python3 recovery_mc.py --no-cas          # must violate (a dropped slot can still be taken)
```

Results (2 subscribers; 2 addresses and depth 1 unless stated):

| Run | States | Result |
|---|---|---|
| 3 publishes, 1 crash | 198,152 | no violation |
| 3 publishes, 2 crashes | 519,637 | no violation |
| 4 publishes, 1 crash, depth 2, 3 addresses | 8,175,587 | no violation |
| `--no-grace` | | NoDup violated |
| `--no-pending` | | RefAgree violated |
| `--no-delivered` | | NoDup violated |
| `--no-id-bound` | | RightAnswer violated |
| `--no-cas` | | RefAgree violated |

Each broken variant prints the shortest trace that leads to its violation.

## Limits

The bounds are small, so this is bounded model checking, not a proof for
every size. The model abstracts the implementation: one topic, one publisher,
no client crashes (those are covered by the single-writer exit cleanup), and
the daemon's request handling is one atomic step per request, which holds
because a handler runs a request to completion under the topic lock.
