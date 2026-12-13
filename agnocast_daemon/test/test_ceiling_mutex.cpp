// SPDX-License-Identifier: Apache-2.0
#include "ceiling_mutex.hpp"
#include "thread_priority.hpp"

#include <gtest/gtest.h>
#include <sched.h>

#include <mutex>
#include <shared_mutex>
#include <thread>
#include <vector>

using thread_priority::Sched;

namespace
{

thread_local std::vector<Sched> t_applied;

bool record(const Sched & s)
{
  t_applied.push_back(s);
  return true;
}

Sched make(int policy, int priority, int nice = 0)
{
  Sched s;
  s.policy = policy;
  s.priority = priority;
  s.nice = nice;
  return s;
}

class CeilingMutexTest : public ::testing::Test
{
protected:
  void SetUp() override
  {
    thread_priority::set_ceiling(make(SCHED_FIFO, 90));
    thread_priority::set_apply_for_test(record);
  }
  void TearDown() override { thread_priority::set_apply_for_test(nullptr); }

  // Runs fn on a fresh thread (its thread_locals start empty) and returns what
  // the priority was set to, in order.
  template <typename Fn>
  static std::vector<Sched> on_thread(Fn fn)
  {
    std::vector<Sched> out;
    std::thread([&] {
      fn();
      out = t_applied;
    }).join();
    return out;
  }
};

}  // namespace

TEST_F(CeilingMutexTest, AThreadAtTheCeilingIsNotChanged)
{
  CeilingSharedMutex m;
  const auto applied = on_thread([&] {
    thread_priority::note_bound(make(SCHED_FIFO, 90));
    std::unique_lock lock(m);
  });
  EXPECT_TRUE(applied.empty());
}

TEST_F(CeilingMutexTest, AnUnboundThreadIsNotChanged)
{
  CeilingMutex m;
  const auto applied = on_thread([&] { std::lock_guard<CeilingMutex> lock(m); });
  EXPECT_TRUE(applied.empty());
}

TEST_F(CeilingMutexTest, ALowerThreadHoldsTheLockAtTheCeiling)
{
  CeilingSharedMutex global;
  CeilingSharedMutex topic;
  CeilingMutex channel;
  const Sched base = make(SCHED_FIFO, 10);
  const auto applied = on_thread([&] {
    thread_priority::note_bound(base);
    {
      std::shared_lock g(global);
      std::unique_lock t(topic);
      std::lock_guard<CeilingMutex> c(channel);
    }
    // A second critical section raises again.
    std::shared_lock g(global);
  });
  // Nested locks raise once; each critical section raises and returns.
  ASSERT_EQ(applied.size(), 4u);
  EXPECT_EQ(applied[0], make(SCHED_FIFO, 90));
  EXPECT_EQ(applied[1], base);
  EXPECT_EQ(applied[2], make(SCHED_FIFO, 90));
  EXPECT_EQ(applied[3], base);
}

TEST_F(CeilingMutexTest, AFailedTryLockReturnsThePriority)
{
  CeilingSharedMutex m;
  std::unique_lock held(m);
  const Sched base = make(SCHED_OTHER, 0, 5);
  const auto applied = on_thread([&] {
    thread_priority::note_bound(base);
    EXPECT_FALSE(m.try_lock_shared());
    EXPECT_FALSE(m.try_lock());
  });
  ASSERT_EQ(applied.size(), 4u);
  EXPECT_EQ(applied[0], make(SCHED_FIFO, 90));
  EXPECT_EQ(applied[1], base);
  EXPECT_EQ(applied[2], make(SCHED_FIFO, 90));
  EXPECT_EQ(applied[3], base);
}

// With the real scheduler: needs the privilege to raise a thread again.
TEST(CeilingMutexReal, RaisesAndReturnsTheThread)
{
  const Sched start = thread_priority::self();
  Sched low = start;
  low.policy = SCHED_OTHER;
  low.priority = 0;
  low.nice = 10;
  Sched during;
  Sched after;
  bool ok = true;
  thread_priority::set_ceiling(start);
  std::thread([&] {
    if (!thread_priority::apply_to_self(low) || !thread_priority::apply_to_self(start)) {
      ok = false;
      return;
    }
    thread_priority::apply_to_self(low);
    thread_priority::note_bound(low);
    CeilingSharedMutex m;
    {
      std::shared_lock lock(m);
      during = thread_priority::self();
    }
    after = thread_priority::self();
  }).join();
  if (!ok) GTEST_SKIP() << "cannot raise a thread back without privilege";
  EXPECT_EQ(during, start);
  EXPECT_EQ(after.nice, 10);
}
