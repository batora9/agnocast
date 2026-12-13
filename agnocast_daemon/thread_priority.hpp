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

  bool operator==(const Sched & o) const
  {
    return policy == o.policy && priority == o.priority && nice == o.nice;
  }
  bool operator!=(const Sched & o) const { return !(*this == o); }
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

// ---- Priority ceiling for the daemon's locks ----
//
// A handler bound below the daemon's launch priority (BIND_THREAD) runs at the
// ceiling while it holds any daemon lock, and at its own priority otherwise:
// the immediate priority ceiling protocol. A task between the two priorities
// can then not preempt a lock holder, so a high-priority handler waits for a
// low-priority one at most for that one's critical section. It covers the
// reader-writer locks too, which PTHREAD_PRIO_PROTECT cannot. The locks of
// ceiling_mutex.hpp call enter_lock() before they take the lock and
// leave_lock() after they released it; nested locks raise once.

// The ceiling: every handler priority is capped at it (cap()). Set at startup.
void set_ceiling(const Sched & s);
Sched ceiling();

// False with AGNOCAST_DAEMON_NO_PRIO_CEILING=1, which turns the ceiling off
// (for the mixed-priority experiment: handlers then hold locks at their
// clients' priority).
bool ceiling_enabled();

// The calling thread now runs at s outside locks (s is at most the ceiling).
void note_bound(const Sched & s);

void enter_lock();
void leave_lock();

// How enter_lock()/leave_lock() change the priority; apply_to_self unless a
// test replaces it.
using ApplyFn = bool (*)(const Sched &);
void set_apply_for_test(ApplyFn fn);

}  // namespace thread_priority
