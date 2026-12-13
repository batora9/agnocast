// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "thread_priority.hpp"

#include <mutex>
#include <shared_mutex>

// The daemon's locks: std::mutex and std::shared_mutex under the priority
// ceiling of thread_priority.hpp. A thread is raised before it takes the lock,
// so it never holds one below the ceiling, and returned after it released the
// last one. Usable with std::lock_guard, std::unique_lock and std::shared_lock.

class CeilingMutex
{
public:
  void lock()
  {
    thread_priority::enter_lock();
    m_.lock();
  }
  bool try_lock()
  {
    thread_priority::enter_lock();
    if (m_.try_lock()) return true;
    thread_priority::leave_lock();
    return false;
  }
  void unlock()
  {
    m_.unlock();
    thread_priority::leave_lock();
  }

private:
  std::mutex m_;
};

class CeilingSharedMutex
{
public:
  void lock()
  {
    thread_priority::enter_lock();
    m_.lock();
  }
  bool try_lock()
  {
    thread_priority::enter_lock();
    if (m_.try_lock()) return true;
    thread_priority::leave_lock();
    return false;
  }
  void unlock()
  {
    m_.unlock();
    thread_priority::leave_lock();
  }
  void lock_shared()
  {
    thread_priority::enter_lock();
    m_.lock_shared();
  }
  bool try_lock_shared()
  {
    thread_priority::enter_lock();
    if (m_.try_lock_shared()) return true;
    thread_priority::leave_lock();
    return false;
  }
  void unlock_shared()
  {
    m_.unlock_shared();
    thread_priority::leave_lock();
  }

private:
  std::shared_mutex m_;
};
