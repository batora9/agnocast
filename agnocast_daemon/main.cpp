// SPDX-License-Identifier: Apache-2.0
#include "memory_allocator.hpp"
#include "metadata_dump.hpp"
#include "metadata_store.hpp"
#include "protocol.h"
#include "socket_server.hpp"

#include <pthread.h>

#include <atomic>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <stdexcept>
#include <string>
#include <thread>

// Global pointer used by the signal handler to request a graceful shutdown.
// Written once (before run()) and read from signal context — safe in practice
// because the signal handler only stores true to an atomic<bool> inside server.
static SocketServer * g_server = nullptr;

static void signal_handler(int /*signo*/) noexcept
{
  if (g_server) {
    g_server->request_shutdown();
  }
}

// Where SIGUSR1 makes the daemon write its metadata (metadata_dump.hpp).
#define AGNOCAST_DAEMON_DUMP_PATH "/tmp/agnocast_daemon_dump.json"

// Serves SIGUSR1 on a thread of its own: a dump takes locks, which a signal
// handler must not. SIGUSR1 is blocked in every thread (main() blocks it before
// any is created), so it is only ever delivered here, through sigwait.
static void dump_on_sigusr1(const MetadataStore & store, const std::atomic<bool> & stopping)
{
  const char * env = std::getenv("AGNOCAST_DAEMON_DUMP_PATH");
  const std::string path = (env != nullptr && env[0] != '\0') ? env : AGNOCAST_DAEMON_DUMP_PATH;
  sigset_t set;
  sigemptyset(&set);
  sigaddset(&set, SIGUSR1);
  for (;;) {
    int signo = 0;
    if (sigwait(&set, &signo) != 0) continue;
    if (stopping.load()) return;
    if (dump_metadata_to_file(store, path)) {
      fprintf(stderr, "agnocast_daemon: metadata dumped to %s\n", path.c_str());
    } else {
      fprintf(stderr, "agnocast_daemon: could not write the metadata dump to %s\n", path.c_str());
    }
  }
}

// Owns the dump thread and stops it on every way out of main()'s try block,
// including an exception, before the store it reads is destroyed.
class DumpThread
{
public:
  explicit DumpThread(const MetadataStore & store)
  : thread_(dump_on_sigusr1, std::cref(store), std::cref(stopping_))
  {
  }
  ~DumpThread()
  {
    stopping_.store(true);
    pthread_kill(thread_.native_handle(), SIGUSR1);
    thread_.join();
  }
  DumpThread(const DumpThread &) = delete;
  DumpThread & operator=(const DumpThread &) = delete;

private:
  std::atomic<bool> stopping_{false};
  std::thread thread_;
};

int main()
{
  // Ignore SIGPIPE so that write() to a disconnected client returns EPIPE
  // instead of killing the daemon.
  signal(SIGPIPE, SIG_IGN);

  // Register graceful-shutdown handlers before creating any resources.
  struct sigaction sa
  {
  };
  sa.sa_handler = signal_handler;
  sigemptyset(&sa.sa_mask);
  sigaction(SIGTERM, &sa, nullptr);
  sigaction(SIGINT, &sa, nullptr);

  // Before any thread exists, so that all of them inherit the mask.
  sigset_t usr1;
  sigemptyset(&usr1);
  sigaddset(&usr1, SIGUSR1);
  pthread_sigmask(SIG_BLOCK, &usr1, nullptr);

  try {
    MemoryAllocator allocator;
    MetadataStore store;
    SocketServer server(store, allocator);

    g_server = &server;
    DumpThread dump_thread(store);

    fprintf(stderr, "agnocast_daemon: started (socket: %s)\n", AGNOCAST_DAEMON_SOCKET_PATH);
    // AGNOCAST_DAEMON_STATE_PATH overrides where the clients' pids are kept.
    const char * state_path = std::getenv("AGNOCAST_DAEMON_STATE_PATH");
    server.begin_recovery(
      (state_path != nullptr && state_path[0] != '\0') ? state_path : AGNOCAST_DAEMON_STATE_PATH);

    server.run();

    g_server = nullptr;
    fprintf(stderr, "agnocast_daemon: shutdown complete\n");
  } catch (const std::exception & e) {
    fprintf(stderr, "agnocast_daemon: fatal error: %s\n", e.what());
    return EXIT_FAILURE;
  }

  return EXIT_SUCCESS;
}
