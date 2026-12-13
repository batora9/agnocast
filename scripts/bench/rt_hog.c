// SPDX-License-Identifier: Apache-2.0
//
// A periodic CPU load for the mixed-priority experiment (run_mixed_prio.bash):
// wakes every period_us, spins for busy_us, and records how late each wake-up
// was. Run it under chrt -f <prio> and taskset, between the priorities of the
// clients, so that it can preempt a low-priority daemon handler that holds a
// lock (priority inversion) and is itself delayed by handlers that run above
// their clients' priority.
//
//   rt_hog <period_us> <busy_us> <duration_s> <out.csv>
//
// The CSV has one line per wake-up: lateness_ns (wake-up minus planned time).

#define _GNU_SOURCE
#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>

static int64_t now_ns(void)
{
  struct timespec ts;
  clock_gettime(CLOCK_MONOTONIC, &ts);
  return (int64_t)ts.tv_sec * 1000000000LL + ts.tv_nsec;
}

int main(int argc, char ** argv)
{
  if (argc != 5) {
    fprintf(stderr, "usage: %s <period_us> <busy_us> <duration_s> <out.csv>\n", argv[0]);
    return 2;
  }
  const int64_t period = atoll(argv[1]) * 1000;
  const int64_t busy = atoll(argv[2]) * 1000;
  const int64_t duration = (int64_t)(atof(argv[3]) * 1e9);
  if (period <= 0 || busy < 0 || busy >= period || duration <= 0) {
    fprintf(stderr, "rt_hog: need 0 <= busy < period and duration > 0\n");
    return 2;
  }
  const size_t max_n = (size_t)(duration / period) + 2;
  int64_t * lateness = calloc(max_n, sizeof(int64_t));
  if (lateness == NULL) return 1;

  size_t n = 0;
  const int64_t start = now_ns();
  int64_t next = start + period;
  while (next < start + duration && n < max_n) {
    struct timespec ts = {(time_t)(next / 1000000000LL), (long)(next % 1000000000LL)};
    while (clock_nanosleep(CLOCK_MONOTONIC, TIMER_ABSTIME, &ts, NULL) == EINTR) {
    }
    const int64_t woke = now_ns();
    lateness[n++] = woke - next;
    while (now_ns() < woke + busy) {
    }
    next += period;
    // A period missed entirely is skipped, as a timer would.
    const int64_t t = now_ns();
    if (t > next) next += ((t - next) / period + 1) * period;
  }

  FILE * f = fopen(argv[4], "w");
  if (f == NULL) {
    perror("rt_hog: fopen");
    return 1;
  }
  fprintf(f, "lateness_ns\n");
  for (size_t i = 0; i < n; i++) fprintf(f, "%lld\n", (long long)lateness[i]);
  fclose(f);
  free(lateness);
  return 0;
}
