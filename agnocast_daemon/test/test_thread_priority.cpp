// SPDX-License-Identifier: Apache-2.0
#include "daemon_test_util.hpp"
#include "thread_priority.hpp"

#include <gtest/gtest.h>
#include <sched.h>
#include <sys/resource.h>
#include <sys/syscall.h>
#include <unistd.h>

#include <atomic>
#include <cstdlib>
#include <thread>

using agnocast_test::DaemonHarness;
using thread_priority::Sched;

namespace
{

pid_t gettid_()
{
  return static_cast<pid_t>(syscall(SYS_gettid));
}

Sched make(int policy, int priority, int nice = 0)
{
  Sched s;
  s.policy = policy;
  s.priority = priority;
  s.nice = nice;
  return s;
}

// A thread that sets its own nice value and stays alive until released.
class NicedThread
{
public:
  explicit NicedThread(int nice)
  : thread_([this, nice] {
      setpriority(PRIO_PROCESS, static_cast<id_t>(gettid_()), nice);
      tid_.store(gettid_());
      while (!release_.load()) std::this_thread::yield();
    })
  {
    while (tid_.load() == 0) std::this_thread::yield();
  }
  ~NicedThread()
  {
    release_.store(true);
    thread_.join();
  }
  pid_t tid() const { return tid_.load(); }

private:
  std::atomic<pid_t> tid_{0};
  std::atomic<bool> release_{false};
  std::thread thread_;
};

}  // namespace

TEST(ThreadPriorityCap, RealTimeClientOfRealTimeDaemonIsCappedAtLaunch)
{
  const Sched launch = make(SCHED_FIFO, 90);
  EXPECT_EQ(thread_priority::cap(make(SCHED_FIFO, 80), launch).priority, 80);
  EXPECT_EQ(thread_priority::cap(make(SCHED_FIFO, 95), launch).priority, 90);
  EXPECT_EQ(thread_priority::cap(make(SCHED_RR, 50), launch).policy, SCHED_RR);
}

TEST(ThreadPriorityCap, NonRealTimeClientOfRealTimeDaemonKeepsItsNice)
{
  const Sched got = thread_priority::cap(make(SCHED_OTHER, 0, 5), make(SCHED_FIFO, 90));
  EXPECT_EQ(got.policy, SCHED_OTHER);
  EXPECT_EQ(got.nice, 5);
}

TEST(ThreadPriorityCap, NoClientRunsAboveANonRealTimeDaemon)
{
  const Sched launch = make(SCHED_OTHER, 0, 0);
  EXPECT_EQ(thread_priority::cap(make(SCHED_FIFO, 80), launch).policy, SCHED_OTHER);
  EXPECT_EQ(thread_priority::cap(make(SCHED_OTHER, 0, -10), launch).nice, 0);
  EXPECT_EQ(thread_priority::cap(make(SCHED_OTHER, 0, 10), launch).nice, 10);
}

TEST(ThreadPriorityCap, DeadlineClientGetsLaunch)
{
  constexpr int kSchedDeadline = 6;
  const Sched got = thread_priority::cap(make(kSchedDeadline, 0), make(SCHED_FIFO, 90));
  EXPECT_EQ(got.policy, SCHED_FIFO);
  EXPECT_EQ(got.priority, 90);
}

TEST(ThreadPriorityRead, ReadsAThreadOfTheProcess)
{
  NicedThread t(7);
  Sched s;
  ASSERT_TRUE(thread_priority::read_thread(getpid(), t.tid(), &s));
  EXPECT_EQ(s.nice, 7);
}

TEST(ThreadPriorityRead, RejectsAThreadOfAnotherProcess)
{
  NicedThread t(7);
  Sched s;
  EXPECT_FALSE(thread_priority::read_thread(1, t.tid(), &s));
}

TEST(BindThread, RunsTheHandlerAtTheClientThreadsPriority)
{
  setenv("AGNOCAST_DAEMON_FOLLOW_CLIENT_PRIO", "1", 1);
  if (!thread_priority::follow_enabled()) GTEST_SKIP() << "read before the variable was set";
  DaemonHarness h;
  NicedThread client(9);
  // dispatch runs on the calling thread, as on the daemon: call it from a
  // thread of its own, whose priority the test may lower.
  int ret = -1;
  BindThreadResponse resp{};
  Sched handler;
  std::thread([&] {
    BindThreadRequest req{};
    req.tid = client.tid();
    ret = h.call(AGNOCAST_CMD_BIND_THREAD, getpid(), &req, sizeof(req), &resp, sizeof(resp));
    handler = thread_priority::self();
  }).join();
  ASSERT_EQ(ret, 0);
  EXPECT_EQ(resp.applied, 1u);
  EXPECT_EQ(resp.nice, 9);
  EXPECT_EQ(handler.nice, 9);
}

TEST(BindThread, RefusesAThreadOfAnotherProcess)
{
  DaemonHarness h;
  NicedThread client(3);
  BindThreadRequest req{};
  req.tid = client.tid();
  EXPECT_EQ(h.call(AGNOCAST_CMD_BIND_THREAD, 1, &req, sizeof(req)), -ESRCH);
}

TEST(BindThread, RefusesAMissingPayload)
{
  DaemonHarness h;
  EXPECT_EQ(h.call(AGNOCAST_CMD_BIND_THREAD, getpid(), nullptr, 0), -EINVAL);
}
