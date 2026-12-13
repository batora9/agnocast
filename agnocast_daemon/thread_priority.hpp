// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <sys/types.h>

// Scheduling of a handler thread, for "Handler priority" in protocol.h.
namespace thread_priority
{

struct Sched
{
  int policy = 0;    // SCHED_*
  int priority = 0;  // sched_priority; 0 for non-real-time policies
  int nice = 0;      // for non-real-time policies
};

// AGNOCAST_DAEMON_FOLLOW_CLIENT_PRIO=1.
bool follow_enabled();

// The calling thread's scheduling.
Sched self();

// The scheduling of thread tid, when it is a thread of process pid. False
// when it is not (or is gone).
bool read_thread(pid_t pid, pid_t tid, Sched * out);

// What a handler serving a thread at client runs at, given the daemon's
// launch scheduling: the client's, capped at launch. A real-time client of a
// non-real-time daemon gets launch; SCHED_DEADLINE (whose bandwidth cannot be
// copied) gets launch.
Sched cap(const Sched & client, const Sched & launch);

// Applies s to the calling thread. False (errno set) when the kernel refused.
bool apply_to_self(const Sched & s);

}  // namespace thread_priority
