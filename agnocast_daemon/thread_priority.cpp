// SPDX-License-Identifier: Apache-2.0
#include "thread_priority.hpp"

#include <sched.h>
#include <sys/resource.h>
#include <sys/syscall.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <cstring>

namespace thread_priority
{
namespace
{

bool is_rt(int policy)
{
  return policy == SCHED_FIFO || policy == SCHED_RR;
}

bool is_thread_of(pid_t pid, pid_t tid)
{
  char path[64];
  snprintf(path, sizeof(path), "/proc/%d/task/%d", static_cast<int>(pid), static_cast<int>(tid));
  return access(path, F_OK) == 0;
}

pid_t self_tid()
{
  return static_cast<pid_t>(syscall(SYS_gettid));
}

}  // namespace

bool follow_enabled()
{
  static const bool enabled = [] {
    const char * v = std::getenv("AGNOCAST_DAEMON_FOLLOW_CLIENT_PRIO");
    return v != nullptr && std::strcmp(v, "1") == 0;
  }();
  return enabled;
}

Sched self()
{
  Sched s;
  // sched_* with 0 and getpriority with the tid act on the calling thread.
  s.policy = sched_getscheduler(0) & ~SCHED_RESET_ON_FORK;
  sched_param p{};
  if (sched_getparam(0, &p) == 0) s.priority = p.sched_priority;
  errno = 0;
  const int n = getpriority(PRIO_PROCESS, static_cast<id_t>(self_tid()));
  if (errno == 0) s.nice = n;
  return s;
}

bool read_thread(pid_t pid, pid_t tid, Sched * out)
{
  if (pid <= 0 || tid <= 0 || !is_thread_of(pid, tid)) return false;
  Sched s;
  const int policy = sched_getscheduler(tid);
  if (policy < 0) return false;
  s.policy = policy & ~SCHED_RESET_ON_FORK;
  sched_param p{};
  if (sched_getparam(tid, &p) != 0) return false;
  s.priority = p.sched_priority;
  errno = 0;
  const int n = getpriority(PRIO_PROCESS, static_cast<id_t>(tid));
  if (errno != 0) return false;
  s.nice = n;
  // The thread may have exited and its tid gone to another process between
  // the check and the reads; then it is no longer listed under pid.
  if (!is_thread_of(pid, tid)) return false;
  *out = s;
  return true;
}

Sched cap(const Sched & client, const Sched & launch)
{
  if (
    !is_rt(client.policy) && client.policy != SCHED_OTHER && client.policy != SCHED_BATCH &&
    client.policy != SCHED_IDLE) {
    return launch;  // SCHED_DEADLINE, or one this code does not know
  }
  if (is_rt(launch.policy)) {
    if (!is_rt(client.policy)) return client;
    Sched s = client;
    s.priority = std::min(client.priority, launch.priority);
    s.nice = launch.nice;
    return s;
  }
  // A non-real-time daemon: no client runs its handler above launch.
  if (is_rt(client.policy)) return launch;
  Sched s = client;
  s.priority = 0;
  s.nice = std::max(client.nice, launch.nice);
  if (launch.policy == SCHED_IDLE) s.policy = SCHED_IDLE;
  return s;
}

bool apply_to_self(const Sched & s)
{
  sched_param p{};
  p.sched_priority = is_rt(s.policy) ? s.priority : 0;
  if (sched_setscheduler(0, s.policy, &p) != 0) return false;
  if (!is_rt(s.policy)) {
    if (setpriority(PRIO_PROCESS, static_cast<id_t>(self_tid()), s.nice) != 0) return false;
  }
  return true;
}

namespace
{

Sched g_ceiling;
ApplyFn g_apply = apply_to_self;

// Per handler thread: what it runs at outside locks, whether that is below the
// ceiling, how many daemon locks it holds and whether entering raised it.
thread_local Sched t_base;
thread_local bool t_lowered = false;
thread_local int t_depth = 0;
thread_local bool t_raised = false;

}  // namespace

void set_ceiling(const Sched & s)
{
  g_ceiling = s;
}

Sched ceiling()
{
  return g_ceiling;
}

bool ceiling_enabled()
{
  static const bool enabled = [] {
    const char * v = std::getenv("AGNOCAST_DAEMON_NO_PRIO_CEILING");
    return !(v != nullptr && std::strcmp(v, "1") == 0);
  }();
  return enabled;
}

void note_bound(const Sched & s)
{
  t_base = s;
  t_lowered = s != g_ceiling && ceiling_enabled();
}

void enter_lock()
{
  if (t_depth++ != 0 || !t_lowered) return;
  t_raised = g_apply(g_ceiling);
}

void leave_lock()
{
  if (--t_depth != 0 || !t_raised) return;
  t_raised = false;
  if (!g_apply(t_base)) {
    fprintf(
      stderr, "agnocast_daemon: could not return a handler to policy %d: %s\n", t_base.policy,
      strerror(errno));
  }
}

void set_apply_for_test(ApplyFn fn)
{
  g_apply = fn != nullptr ? fn : apply_to_self;
}

}  // namespace thread_priority
