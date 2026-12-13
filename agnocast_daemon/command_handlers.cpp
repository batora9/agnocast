// SPDX-License-Identifier: Apache-2.0
#include "command_handlers.hpp"

#include "bench_timing.hpp"
#include "persist.hpp"

#include <fcntl.h>
#include <mqueue.h>
#include <signal.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <map>
#include <memory>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#ifndef AGNOCAST_VERSION
#define AGNOCAST_VERSION "2.3.5"
#endif

namespace
{

SubscriberInfo * find_subscriber_info(TopicWrapper * wrapper, int32_t subscriber_id)
{
  auto it = wrapper->topic.sub_info_map.find(subscriber_id);
  return (it != wrapper->topic.sub_info_map.end()) ? &it->second : nullptr;
}

PublisherInfo * find_publisher_info(TopicWrapper * wrapper, int32_t publisher_id)
{
  auto it = wrapper->topic.pub_info_map.find(publisher_id);
  return (it != wrapper->topic.pub_info_map.end()) ? &it->second : nullptr;
}

// Mirrors agnocastlib create_shm_name / create_mq_name_for_agnocast_publish.
std::string make_shm_name(pid_t pid)
{
  return "/agnocast@" + std::to_string(pid);
}

std::string make_mq_name_for_publish(const std::string & topic_name, int32_t subscriber_id)
{
  if (topic_name.empty() || topic_name[0] != '/') {
    return {};
  }
  std::string mq_name = topic_name;
  mq_name[0] = '@';
  mq_name = "/agnocast" + mq_name + "@" + std::to_string(subscriber_id);
  for (size_t i = 1; i < mq_name.size(); ++i) {
    if (mq_name[i] == '/') {
      mq_name[i] = '_';
    }
  }
  return mq_name;
}

int64_t monotonic_ns()
{
  timespec ts{};
  clock_gettime(CLOCK_MONOTONIC, &ts);
  return static_cast<int64_t>(ts.tv_sec) * 1000000000LL + ts.tv_nsec;
}

int64_t env_ms(const char * name, int64_t fallback)
{
  const char * v = std::getenv(name);
  if (v == nullptr || v[0] == '\0') return fallback;
  const long long n = std::strtoll(v, nullptr, 10);
  return n >= 0 ? static_cast<int64_t>(n) : fallback;
}

// Field 22 of /proc/<pid>/stat and the state letter (field 3), or 0 and '?'
// when they cannot be read (another pid namespace, no /proc).
uint64_t proc_starttime(pid_t pid, char * state = nullptr)
{
  if (state != nullptr) *state = '?';
  char path[64];
  std::snprintf(path, sizeof(path), "/proc/%d/stat", static_cast<int>(pid));
  std::ifstream ifs(path);
  std::string line;
  if (!std::getline(ifs, line)) return 0;
  // The command name may contain spaces and parentheses: start after the last ')'.
  const size_t rp = line.rfind(')');
  if (rp == std::string::npos || rp + 2 >= line.size()) return 0;
  const char * p = line.c_str() + rp + 2;
  if (state != nullptr) *state = *p;
  for (int field = 3; field < 22; field++) {
    p = std::strchr(p, ' ');
    if (p == nullptr) return 0;
    p++;
  }
  return std::strtoull(p, nullptr, 10);
}

// False only when the process (pid, starttime) is known to be gone: kill()
// says ESRCH, the pid now names a process started at another time, or it is
// a zombie. What cannot be told counts as alive (taking a live client for
// dead would let a publisher reuse memory it still reads).
bool proc_alive(pid_t pid, uint64_t starttime)
{
  if (pid <= 0) return false;
  if (kill(pid, 0) != 0 && errno == ESRCH) return false;
  char state = '?';
  const uint64_t now = proc_starttime(pid, &state);
  if (state == 'Z' || state == 'X') return false;
  if (starttime != 0 && now != 0 && now != starttime) return false;
  return true;
}

// Fault injection for the restart recovery evaluation: with
// AGNOCAST_DAEMON_FAULT_POINT=<name> and AGNOCAST_DAEMON_FAULT_HIT=<n>, the
// daemon SIGKILLs itself the n-th time it passes that point. Points:
//   publish_before_reply  a publish committed and pushed, its reply not sent
//   receive_before_reply  a receive committed, its reply not sent
//   corrupt_reference     a publish sets the reference bit of a subscriber id
//                         that does not exist, as a bug would (with
//                         AGNOCAST_DAEMON_CHECK=1 the next publish aborts)
bool fault_due(const char * name)
{
  static const char * armed = std::getenv("AGNOCAST_DAEMON_FAULT_POINT");
  if (armed == nullptr || std::strcmp(armed, name) != 0) return false;
  static const long hit = std::max(
    1L,
    std::strtol(
      std::getenv("AGNOCAST_DAEMON_FAULT_HIT") != nullptr ? std::getenv("AGNOCAST_DAEMON_FAULT_HIT")
                                                          : "1",
      nullptr, 10));
  static std::atomic<long> passed{0};
  return passed.fetch_add(1) + 1 == hit;
}

void fault_point(const char * name)
{
  if (fault_due(name)) {
    fprintf(stderr, "agnocast_daemon: fault point %s reached; killing itself\n", name);
    kill(getpid(), SIGKILL);
  }
}

// AGNOCAST_DAEMON_CHECK=1: a reference bit must belong to a subscriber of the
// topic. The daemon aborts on a violation, as an assertion would.
void check_references(const TopicWrapper * wrapper)
{
  static const bool enabled = std::getenv("AGNOCAST_DAEMON_CHECK") != nullptr;
  if (!enabled) return;
  for (const auto & [eid, en] : wrapper->topic.entries) {
    for (size_t w = 0; w < AtomicSubscriberBitmap::kWords; w++) {
      for (uint64_t bits = en.referencing_subscribers.words[w].load(); bits != 0;
           bits &= bits - 1) {
        const auto id = static_cast<int32_t>(w * 64 + static_cast<size_t>(__builtin_ctzll(bits)));
        if (wrapper->topic.sub_info_map.count(id) == 0) {
          fprintf(
            stderr, "agnocast_daemon: entry %lld references unknown subscriber %d; aborting\n",
            static_cast<long long>(eid), id);
          abort();
        }
      }
    }
  }
}

// Notification targets collected under the topic lock, written to after it is
// released. Reused across calls so the publish path allocates nothing once the
// high-water mark is reached.
thread_local std::vector<int> t_notify_fds;

// Mirrors agnocast_kmod's notify loop over publisher_info::notify_ctxs. The
// kernel module signals each subscriber's eventfd_ctx; the daemon holds the
// descriptors themselves (received over SCM_RIGHTS at registration) and writes
// to them, which is the same wakeup with one write(2) per subscriber.
void notify_subscribers(const std::vector<int> & notify_fds)
{
  const uint64_t one = 1;
  for (const int efd : notify_fds) {
    // An eventfd counter saturates at UINT64_MAX-1 and only then returns EAGAIN,
    // which means the subscriber has not drained an earlier notification yet —
    // it is already awake, so there is nothing to report.
    if (write(efd, &one, sizeof(one)) == -1 && errno != EAGAIN) {
      fprintf(stderr, "agnocast_daemon: eventfd write failed (fd=%d): %s\n", efd, strerror(errno));
    }
  }
}

// Unix seqpacket messages are capped by net.core.wmem_max (~208 KiB here). The
// inline query responses are much larger if sent in full, so send only the
// prefix that contains topic_num/entry_num and the used slots.
static_assert(offsetof(GetTopicListResponse, topic_names) == sizeof(uint32_t));
static_assert(offsetof(GetNodeTopicsResponse, topic_names) == sizeof(uint32_t));
static_assert(offsetof(GetTopicSubscriberInfoResponse, entries) == sizeof(uint32_t));
static_assert(offsetof(GetTopicPublisherInfoResponse, entries) == sizeof(uint32_t));

uint32_t packed_topic_list_bytes(uint32_t topic_num)
{
  return static_cast<uint32_t>(
    sizeof(uint32_t) + static_cast<size_t>(topic_num) * AGNOCAST_PROTO_TOPIC_NAME_BUFFER_SIZE);
}

uint32_t packed_topic_info_bytes(uint32_t entry_num)
{
  return static_cast<uint32_t>(
    sizeof(uint32_t) + static_cast<size_t>(entry_num) * sizeof(AgnocastTopicInfoEntry));
}

void unlink_posix_resources_for_exit(
  pid_t pid, const std::vector<ExitSubscriptionEntry> & exit_subscriptions)
{
  const std::string shm_name = make_shm_name(pid);
  if (shm_unlink(shm_name.c_str()) < 0 && errno != ENOENT) {
    fprintf(
      stderr, "agnocast_daemon: shm_unlink(%s) failed (pid=%d): %s\n", shm_name.c_str(), pid,
      strerror(errno));
  }

  for (const auto & entry : exit_subscriptions) {
    const std::string mq_name = make_mq_name_for_publish(entry.topic_name, entry.subscriber_id);
    if (mq_name.empty()) continue;
    if (mq_unlink(mq_name.c_str()) < 0 && errno != ENOENT) {
      fprintf(
        stderr, "agnocast_daemon: mq_unlink(%s) failed (pid=%d): %s\n", mq_name.c_str(), pid,
        strerror(errno));
    }
  }
}

EntryNode * find_message_entry(TopicStruct & topic, int64_t entry_id)
{
  auto it = topic.entries.find(entry_id);
  return (it != topic.entries.end()) ? &it->second : nullptr;
}

bool is_referenced(const EntryNode & en)
{
  return en.referencing_subscribers.any();
}

int add_subscriber_reference(EntryNode & en, int32_t id)
{
  if (id < 0 || id >= static_cast<int32_t>(AGNOCAST_PROTO_MAX_TOPIC_LOCAL_ID)) {
    return -EINVAL;
  }
  if (en.referencing_subscribers.test_and_set(static_cast<size_t>(id))) {
    return -EALREADY;
  }
  return 0;
}

// Applies the releases a subscriber has queued in its channel's release ring.
// The caller holds the topic lock (shared is enough: the reference bits are
// atomic and the entries map is not modified); the channel mutex keeps two
// shared holders from consuming the same slots.
void drain_release_ring(TopicWrapper * wrapper, SubscriberInfo & sub)
{
  SubscriberChannel * channel = sub.channel.get();
  if (channel == nullptr) return;

  std::lock_guard<CeilingMutex> lock(channel->mtx);
  AgnocastReleaseRing & ring = channel->shm->release;
  const uint64_t head = __atomic_load_n(&ring.head, __ATOMIC_ACQUIRE);
  uint64_t tail = channel->release_tail;
  if (head - tail > AGNOCAST_RELEASE_RING_SLOTS) {
    // head is the subscriber's to write; one behind tail or more than a ring
    // ahead is not something a well-behaved subscriber produces.
    tail = head;
  }
  for (; tail != head; ++tail) {
    const int64_t entry_id =
      __atomic_load_n(&ring.entry_ids[tail % AGNOCAST_RELEASE_RING_SLOTS], __ATOMIC_RELAXED);
    EntryNode * en = find_message_entry(wrapper->topic, entry_id);
    if (en != nullptr && en->referencing_subscribers.test_and_clear(static_cast<size_t>(sub.id))) {
      PERSIST(ref(*wrapper, *en, sub.id, false));
    }
  }
  channel->release_tail = tail;
  __atomic_store_n(&ring.tail, tail, __ATOMIC_RELEASE);
}

void drain_release_rings(TopicWrapper * wrapper)
{
  for (auto & [id, sub] : wrapper->topic.sub_info_map) {
    (void)id;
    drain_release_ring(wrapper, sub);
  }
}

int insert_subscriber_info(
  TopicWrapper * wrapper, const char * node_name, pid_t subscriber_pid, uint32_t qos_depth,
  bool qos_is_transient_local, bool qos_is_reliable, bool is_take_sub,
  bool ignore_local_publications, bool is_bridge, SubscriberInfo ** out)
{
  if (wrapper->topic.sub_info_map.size() >= AGNOCAST_PROTO_MAX_SUBSCRIBER_NUM) {
    return -ENOBUFS;
  }
  if (wrapper->topic.current_pubsub_id >= static_cast<int32_t>(AGNOCAST_PROTO_MAX_TOPIC_LOCAL_ID)) {
    return -ENOSPC;
  }

  const int32_t new_id = wrapper->topic.current_pubsub_id++;
  SubscriberInfo info;
  info.id = new_id;
  info.domain_id = wrapper->domain_id;
  info.pid = subscriber_pid;
  info.qos_depth = qos_depth;
  info.qos_is_transient_local = qos_is_transient_local;
  info.qos_is_reliable = qos_is_reliable;
  info.latest_received_entry_id =
    qos_is_transient_local ? -1 : static_cast<int64_t>(wrapper->topic.current_entry_id++);
  info.node_name = node_name;
  info.is_take_sub = is_take_sub;
  info.ignore_local_publications = ignore_local_publications;
  info.need_mmap_update = true;
  info.is_bridge = is_bridge;

  auto [it, inserted] = wrapper->topic.sub_info_map.emplace(new_id, std::move(info));
  if (!inserted) return -ENOMEM;
  *out = &it->second;
  PERSIST(counters(*wrapper));
  PERSIST(sub_put(*wrapper, it->second));
  return 0;
}

int insert_publisher_info(
  TopicWrapper * wrapper, const char * node_name, pid_t publisher_pid, uint32_t qos_depth,
  bool qos_is_transient_local, bool is_bridge, PublisherInfo ** out)
{
  if (wrapper->topic.pub_info_map.size() >= AGNOCAST_PROTO_MAX_PUBLISHER_NUM) {
    return -ENOBUFS;
  }
  if (wrapper->topic.current_pubsub_id >= static_cast<int32_t>(AGNOCAST_PROTO_MAX_TOPIC_LOCAL_ID)) {
    return -ENOSPC;
  }

  const int32_t new_id = wrapper->topic.current_pubsub_id++;
  PublisherInfo info;
  info.id = new_id;
  info.domain_id = wrapper->domain_id;
  info.pid = publisher_pid;
  info.node_name = node_name;
  info.qos_depth = qos_depth;
  info.qos_is_transient_local = qos_is_transient_local;
  info.entries_num = 0;
  info.is_bridge = is_bridge;

  auto [it, inserted] = wrapper->topic.pub_info_map.emplace(new_id, std::move(info));
  if (!inserted) return -ENOMEM;
  *out = &it->second;
  PERSIST(counters(*wrapper));
  PERSIST(pub_put(*wrapper, it->second));
  return 0;
}

int set_publisher_shm_info(
  const TopicWrapper * wrapper, pid_t subscriber_pid, MemoryAllocator & allocator,
  AgnocastPublisherShmInfo * pub_shm_infos, uint32_t pub_shm_infos_size, uint32_t * ret_pub_shm_num,
  MetadataStore & store)
{
  uint32_t publisher_num = 0;
  for (const auto & [id, pub_info] : wrapper->topic.pub_info_map) {
    (void)id;
    if (subscriber_pid == pub_info.pid) continue;

    ProcessInfo * proc_info = store.find_process(pub_info.pid);
    if (!proc_info || proc_info->exited) continue;

    const int ret = allocator.reference_memory(proc_info->mempool_entry, subscriber_pid);
    if (ret < 0) {
      if (ret == -EEXIST) continue;
      return ret;
    }
    PERSIST(map_put(subscriber_pid, proc_info->mempool_entry->addr));

    if (publisher_num == pub_shm_infos_size) return -ENOBUFS;

    pub_shm_infos[publisher_num].pid = pub_info.pid;
    pub_shm_infos[publisher_num].shm_addr = proc_info->mempool_entry->addr;
    pub_shm_infos[publisher_num].shm_size = allocator.mempool_size_bytes();
    publisher_num++;
  }
  *ret_pub_shm_num = publisher_num;
  return 0;
}

int release_msgs_to_meet_depth(
  TopicWrapper * wrapper, PublisherInfo * pub_info, PublishMsgResponse * resp)
{
  resp->released_num = 0;
  if (pub_info->entries_num <= pub_info->qos_depth) return 0;

  uint32_t num_search_entries = pub_info->entries_num - pub_info->qos_depth;
  auto it = wrapper->topic.entries.begin();

  while (num_search_entries > 0 && resp->released_num < AGNOCAST_PROTO_MAX_RELEASE_NUM) {
    if (it == wrapper->topic.entries.end()) return -ENODATA;

    EntryNode & en = it->second;
    const int64_t entry_id = en.entry_id;
    ++it;

    if (en.publisher_id != pub_info->id) continue;
    num_search_entries--;

    if (is_referenced(en)) continue;

    resp->released_addrs[resp->released_num++] = en.msg_virtual_address;
    PERSIST(entry_del(*wrapper, en));
    wrapper->topic.entries.erase(entry_id);
    pub_info->entries_num--;
  }
  return 0;
}

int receive_msg_core(
  TopicWrapper * wrapper, SubscriberInfo * sub_info, int32_t subscriber_id,
  ReceiveMsgResponse * resp, MetadataStore & store)
{
  resp->entry_num = 0;
  resp->call_again = false;

  if (wrapper->topic.entries.empty()) return 0;

  const int64_t newest_entry_id = wrapper->topic.entries.rbegin()->first;
  const int64_t latest_received_entry_id = sub_info->latest_received_entry_id;
  const int64_t qos_start = newest_entry_id - static_cast<int64_t>(sub_info->qos_depth) + 1;
  const int64_t start_entry_id =
    (qos_start > latest_received_entry_id) ? qos_start : (latest_received_entry_id + 1);

  auto it = wrapper->topic.entries.lower_bound(start_entry_id);
  for (; it != wrapper->topic.entries.end(); ++it) {
    EntryNode & en = it->second;

    if (resp->entry_num == AGNOCAST_PROTO_MAX_RECEIVE_NUM) {
      resp->call_again = true;
      break;
    }

    PublisherInfo * pub_info = find_publisher_info(wrapper, en.publisher_id);
    if (!pub_info) return -ENODATA;

    ProcessInfo * proc_info = store.find_process(pub_info->pid);
    if (!proc_info || proc_info->exited) continue;

    if (sub_info->ignore_local_publications && (sub_info->pid == pub_info->pid)) {
      continue;
    }

    const int ret = add_subscriber_reference(en, subscriber_id);
    if (ret < 0) return ret;
    PERSIST(ref(*wrapper, en, subscriber_id, true));

    resp->entry_ids[resp->entry_num] = en.entry_id;
    resp->entry_addrs[resp->entry_num] = en.msg_virtual_address;
    resp->publisher_ids[resp->entry_num] = en.publisher_id;
    resp->entry_num++;
  }

  if (resp->entry_num > 0) {
    sub_info->latest_received_entry_id = resp->entry_ids[resp->entry_num - 1];
    PERSIST(sub_cursor(*wrapper, *sub_info));
  }
  return 0;
}

// Caller holds channel.mtx.
void set_ipc_pending(SubscriberChannel & channel, bool pending)
{
  channel.ipc_pending = pending;
  __atomic_store_n(&channel.shm->push.ipc_pending, pending ? 1U : 0U, __ATOMIC_RELEASE);
}

// Drops the oldest unread push slots so that `incoming` more leave at most the
// subscriber's depth unread (see AgnocastPushRing). A slot is dropped only by
// winning the compare-and-swap on tail, so the subscriber has not taken it and
// never will; its reference is then cleared. false when the tail the
// subscriber left is implausible. Caller holds channel.mtx.
bool drop_oldest_pushed(
  TopicWrapper * wrapper, const SubscriberInfo & sub, SubscriberChannel & channel,
  uint32_t incoming)
{
  AgnocastPushRing & ring = channel.shm->push;
  uint64_t tail = __atomic_load_n(&ring.tail, __ATOMIC_ACQUIRE);
  for (;;) {
    const uint64_t unread = channel.push_head - tail;
    if (unread > AGNOCAST_PUSH_RING_SLOTS) return false;
    if (unread == 0 || unread + incoming <= sub.qos_depth) return true;
    const uint64_t drop = std::min<uint64_t>(unread, unread + incoming - sub.qos_depth);
    // A failed swap reloads tail: the subscriber took some, so fewer may need dropping.
    if (!__atomic_compare_exchange_n(
          &ring.tail, &tail, tail + drop, false, __ATOMIC_ACQ_REL, __ATOMIC_ACQUIRE)) {
      continue;
    }
    for (uint64_t pos = tail; pos != tail + drop; pos++) {
      EntryNode * en =
        find_message_entry(wrapper->topic, channel.pushed_ids[pos % AGNOCAST_PUSH_RING_SLOTS]);
      if (
        en != nullptr && en->referencing_subscribers.test_and_clear(static_cast<size_t>(sub.id))) {
        PERSIST(ref(*wrapper, *en, sub.id, false));
      }
    }
    tail += drop;
  }
}

// The entry the publish being served has just added, and the newest entry the
// topic had before it. A subscriber whose receive position is at or past
// prev_newest is due exactly that entry: it is the newest, inside every
// keep-last window, and its publisher is the live caller. Pushing it then needs
// none of receive_msg_core's per-subscriber lookups.
struct FreshEntry
{
  EntryNode * en;
  int64_t prev_newest;
};

bool fast_push_enabled()
{
  static const bool enabled = [] {
    const char * v = std::getenv("AGNOCAST_DAEMON_FAST_PUSH");
    return v == nullptr || std::strcmp(v, "0") != 0;
  }();
  return enabled;
}

// Runs the subscriber's receive at publish time and leaves the result in its
// channel's push ring (see AgnocastPushRing). The caller holds the topic lock
// exclusively and writes the subscriber's eventfd afterwards. fresh is null
// unless the publish added an entry (see FreshEntry).
void push_receive(
  TopicWrapper * wrapper, SubscriberInfo & sub, MetadataStore & store,
  const FreshEntry * fresh = nullptr)
{
  SubscriberChannel * channel = sub.channel.get();
  if (channel == nullptr) return;

  std::lock_guard<CeilingMutex> lock(channel->mtx);
  if (channel->ipc_pending) return;
  if (sub.need_mmap_update) {
    // Publisher shm infos travel only in a receive reply.
    set_ipc_pending(*channel, true);
    return;
  }

  AgnocastPushRing & ring = channel->shm->push;
  const uint64_t tail = __atomic_load_n(&ring.tail, __ATOMIC_ACQUIRE);
  const uint64_t unread = channel->push_head - tail;
  // A windowed subscriber's unread slots never exceed its depth: the oldest
  // are dropped below to make room. Otherwise a full depth sends it back to
  // the request, which applies keep-last itself. An implausible tail (the
  // subscriber can write it) lands here as well.
  const bool windowed = sub.qos_depth + AGNOCAST_PROTO_MAX_RECEIVE_NUM <= AGNOCAST_PUSH_RING_SLOTS;
  if (
    unread > AGNOCAST_PUSH_RING_SLOTS ||
    (!windowed && (unread >= sub.qos_depth ||
                   AGNOCAST_PUSH_RING_SLOTS - unread < AGNOCAST_PROTO_MAX_RECEIVE_NUM))) {
    set_ipc_pending(*channel, true);
    return;
  }

  thread_local ReceiveMsgResponse resp;
  if (
    fresh != nullptr && fast_push_enabled() && sub.qos_depth > 0 &&
    sub.latest_received_entry_id >= fresh->prev_newest) {
    EntryNode & en = *fresh->en;
    resp.entry_num = 0;
    resp.call_again = false;
    if (add_subscriber_reference(en, sub.id) < 0) {
      set_ipc_pending(*channel, true);
      return;
    }
    PERSIST(ref(*wrapper, en, sub.id, true));
    resp.entry_ids[0] = en.entry_id;
    resp.entry_addrs[0] = en.msg_virtual_address;
    resp.publisher_ids[0] = en.publisher_id;
    resp.entry_num = 1;
    sub.latest_received_entry_id = en.entry_id;
    PERSIST(sub_cursor(*wrapper, sub));
  } else if (receive_msg_core(wrapper, &sub, sub.id, &resp, store) < 0) {
    // Nothing was delivered, so give back the references it did take.
    for (uint16_t i = 0; i < resp.entry_num; i++) {
      EntryNode * en = find_message_entry(wrapper->topic, resp.entry_ids[i]);
      if (
        en != nullptr && en->referencing_subscribers.test_and_clear(static_cast<size_t>(sub.id))) {
        PERSIST(ref(*wrapper, *en, sub.id, false));
      }
    }
    set_ipc_pending(*channel, true);
    return;
  }

  if (windowed && !drop_oldest_pushed(wrapper, sub, *channel, resp.entry_num)) {
    for (uint16_t i = 0; i < resp.entry_num; i++) {
      EntryNode * en = find_message_entry(wrapper->topic, resp.entry_ids[i]);
      if (
        en != nullptr && en->referencing_subscribers.test_and_clear(static_cast<size_t>(sub.id))) {
        PERSIST(ref(*wrapper, *en, sub.id, false));
      }
    }
    set_ipc_pending(*channel, true);
    return;
  }

  uint64_t head = channel->push_head;
  for (uint16_t i = 0; i < resp.entry_num; i++, head++) {
    AgnocastPushSlot & slot = ring.slots[head % AGNOCAST_PUSH_RING_SLOTS];
    channel->pushed_ids[head % AGNOCAST_PUSH_RING_SLOTS] = resp.entry_ids[i];
    __atomic_store_n(&slot.entry_id, resp.entry_ids[i], __ATOMIC_RELAXED);
    __atomic_store_n(&slot.entry_addr, resp.entry_addrs[i], __ATOMIC_RELAXED);
    __atomic_store_n(&slot.publisher_id, resp.publisher_ids[i], __ATOMIC_RELAXED);
  }
  channel->push_head = head;
  __atomic_store_n(&ring.head, head, __ATOMIC_RELEASE);
  if (resp.call_again) set_ipc_pending(*channel, true);
}

void cleanup_unreferenced_entries_from_exited_publishers(
  TopicWrapper * wrapper, int32_t subscriber_id, MetadataStore & store)
{
  std::vector<int64_t> to_remove;
  for (auto & [entry_id, en] : wrapper->topic.entries) {
    (void)entry_id;
    if (en.referencing_subscribers.test_and_clear(static_cast<size_t>(subscriber_id))) {
      PERSIST(ref(*wrapper, en, subscriber_id, false));
    }

    if (is_referenced(en)) continue;

    PublisherInfo * pub_info = find_publisher_info(wrapper, en.publisher_id);
    if (!pub_info) continue;

    ProcessInfo * proc_info = store.find_process(pub_info->pid);
    if (proc_info && !proc_info->exited) continue;

    to_remove.push_back(en.entry_id);
    pub_info->entries_num--;
    if (pub_info->entries_num == 0) {
      PERSIST(pub_del(*wrapper, *pub_info));
      wrapper->topic.pub_info_map.erase(pub_info->id);
    }
  }
  for (int64_t eid : to_remove) {
    PERSIST(entry_del(*wrapper, wrapper->topic.entries.at(eid)));
    wrapper->topic.entries.erase(eid);
  }
}

void try_remove_empty_topic(MetadataStore & store, const TopicKey & key)
{
  auto it = store.topic_map_.find(key);
  if (it == store.topic_map_.end()) return;
  TopicWrapper * wrapper = it->second.get();
  if (!wrapper->topic.pub_info_map.empty() || !wrapper->topic.sub_info_map.empty()) return;
  for (auto & [eid, en] : wrapper->topic.entries) {
    (void)eid;
    PERSIST(entry_del(*wrapper, en));
  }
  wrapper->topic.entries.clear();
  PERSIST(topic_del(*wrapper));
  store.topic_map_.erase(it);
}

const char * notify_mq_topic_name(const TopicWrapper * wrapper)
{
  // Without a domain-bridge rename rule, the canonical MQ topic name equals the wrapper key.
  return wrapper->key.c_str();
}

int get_process_num(const MetadataStore & store)
{
  return static_cast<int>(store.proc_info_map_.size());
}

int get_process_num_in_domain(const MetadataStore & store, uint32_t domain_id)
{
  int count = 0;
  for (const auto & [pid, proc] : store.proc_info_map_) {
    (void)pid;
    if (!proc.exited && proc.domain_id == domain_id) {
      count++;
    }
  }
  return count;
}

bool has_alive_performance_bridge_manager(const MetadataStore & store, uint32_t domain_id)
{
  for (const auto & [pid, proc] : store.proc_info_map_) {
    (void)pid;
    if (proc.domain_id == domain_id && proc.is_performance_bridge_manager && !proc.exited) {
      return true;
    }
  }
  return false;
}

BridgeInfo * find_bridge_info(MetadataStore & store, const std::string & topic_name)
{
  auto it = store.bridge_map_.find(topic_name);
  return (it != store.bridge_map_.end()) ? &it->second : nullptr;
}

}  // namespace

// ============================================================
// CommandHandlers
// ============================================================

namespace
{

// Differs between daemon runs: the pid in the high half, the start time in the
// low one. Never 0, which clients use for "not known yet".
uint64_t make_instance_id()
{
  timespec ts{};
  clock_gettime(CLOCK_MONOTONIC, &ts);
  const uint64_t ns = static_cast<uint64_t>(ts.tv_sec) * 1000000000ULL + ts.tv_nsec;
  const uint64_t id = (static_cast<uint64_t>(getpid()) << 32) ^ (ns & 0xffffffffULL) ^ (ns >> 32);
  return id != 0 ? id : 1;
}

}  // namespace

CommandHandlers::CommandHandlers(MetadataStore & store, MemoryAllocator & allocator)
: store_(store),
  allocator_(allocator),
  instance_(make_instance_id()),
  launch_sched_(thread_priority::self())
{
  thread_priority::set_ceiling(launch_sched_);
}

void CommandHandlers::send_response(int fd, int32_t error_code)
{
  send_response(fd, error_code, nullptr, 0);
}

void CommandHandlers::send_response(
  int fd, int32_t error_code, const void * payload, uint32_t payload_size)
{
  // Whatever the request changed is durable before the client hears of it,
  // and the handler still holds its locks here (see persist.hpp).
  PERSIST(commit());
  ResponseHeader hdr{error_code, payload_size};
  iovec iov[3];
  int n_iov = 0;
  iov[n_iov++] = {const_cast<ResponseHeader *>(&hdr), sizeof(hdr)};
  if (payload != nullptr && payload_size > 0) {
    iov[n_iov++] = {const_cast<void *>(payload), payload_size};
  }
#ifdef AGNOCAST_BENCH_TIMING
  BenchTimingTrailer trailer{};
  ::agnocast_daemon_bench::fill_trailer(trailer);
  iov[n_iov++] = {&trailer, sizeof(trailer)};
#endif
  msghdr msg{};
  msg.msg_iov = iov;
  msg.msg_iovlen = static_cast<size_t>(n_iov);
  if (sendmsg(fd, &msg, MSG_NOSIGNAL) < 0) {
    std::fprintf(
      stderr, "agnocast_daemon: send_response failed: %s (payload_size=%u)\n", std::strerror(errno),
      payload_size);
  }
}

void CommandHandlers::dispatch(
  int client_fd, pid_t client_pid, const RequestHeader & hdr, const void * payload, int recv_fd)
{
  // Only these two commands have a use for an attached descriptor. Close
  // anything that arrives on another command rather than letting it accumulate.
  if (
    recv_fd >= 0 && hdr.command != AGNOCAST_CMD_ADD_SUBSCRIBER &&
    hdr.command != AGNOCAST_CMD_ATTACH_SUBSCRIBER_CHANNEL &&
    hdr.command != AGNOCAST_CMD_RESTORE_SUBSCRIBER) {
    close(recv_fd);
    recv_fd = -1;
  }

  gate_on_recovery(client_pid, hdr.command);
  static const bool debug_recovery = std::getenv("AGNOCAST_DAEMON_RECOVERY_DEBUG") != nullptr;
  if (debug_recovery && hdr.command >= AGNOCAST_CMD_RESTORE_PROCESS) {
    int32_t id = -1;
    if (hdr.command == AGNOCAST_CMD_RESTORE_PUBLISHER && payload) {
      id = static_cast<const RestorePublisherRequest *>(payload)->publisher_id;
    } else if (hdr.command == AGNOCAST_CMD_RESTORE_SUBSCRIBER && payload) {
      id = static_cast<const RestoreSubscriberRequest *>(payload)->subscriber_id;
    } else if (hdr.command == AGNOCAST_CMD_RESTORE_ENTRIES && payload) {
      id = static_cast<const RestoreEntriesRequest *>(payload)->pubsub_id;
    }
    fprintf(
      stderr, "agnocast_daemon: [debug] fd=%d pid=%d cmd=%u id=%d\n", client_fd, client_pid,
      hdr.command, id);
  }

  switch (static_cast<CommandType>(hdr.command)) {
    case AGNOCAST_CMD_GET_VERSION:
      handle_get_version(client_fd);
      break;
    case AGNOCAST_CMD_ADD_PROCESS:
      handle_add_process(client_fd, client_pid, payload);
      break;
    case AGNOCAST_CMD_ADD_SUBSCRIBER:
      handle_add_subscriber(client_fd, client_pid, payload, recv_fd);
      break;
    case AGNOCAST_CMD_ADD_PUBLISHER:
      handle_add_publisher(client_fd, client_pid, payload);
      break;
    case AGNOCAST_CMD_RELEASE_SUB_REF:
      handle_release_sub_ref(client_fd, client_pid, payload);
      break;
    case AGNOCAST_CMD_PUBLISH_MSG:
      handle_publish_msg(client_fd, client_pid, payload);
      break;
    case AGNOCAST_CMD_RECEIVE_MSG:
      handle_receive_msg(client_fd, client_pid, payload);
      break;
    case AGNOCAST_CMD_TAKE_MSG:
      handle_take_msg(client_fd, client_pid, payload);
      break;
    case AGNOCAST_CMD_GET_SUBSCRIBER_NUM:
      handle_get_subscriber_num(client_fd, client_pid, payload);
      break;
    case AGNOCAST_CMD_GET_EXIT_PROCESS:
      handle_get_exit_process(client_fd);
      break;
    case AGNOCAST_CMD_GET_SUBSCRIBER_QOS:
      handle_get_subscriber_qos(client_fd, client_pid, payload);
      break;
    case AGNOCAST_CMD_GET_PUBLISHER_QOS:
      handle_get_publisher_qos(client_fd, client_pid, payload);
      break;
    case AGNOCAST_CMD_ADD_BRIDGE:
      handle_add_bridge(client_fd, client_pid, payload);
      break;
    case AGNOCAST_CMD_REMOVE_BRIDGE:
      handle_remove_bridge(client_fd, client_pid, payload);
      break;
    case AGNOCAST_CMD_GET_PUBLISHER_NUM:
      handle_get_publisher_num(client_fd, client_pid, payload);
      break;
    case AGNOCAST_CMD_REMOVE_SUBSCRIBER:
      handle_remove_subscriber(client_fd, client_pid, payload);
      break;
    case AGNOCAST_CMD_REMOVE_PUBLISHER:
      handle_remove_publisher(client_fd, client_pid, payload);
      break;
    case AGNOCAST_CMD_CHECK_AND_REQUEST_BRIDGE_SHUTDOWN:
      handle_check_and_request_bridge_shutdown(client_fd, client_pid);
      break;
    case AGNOCAST_CMD_GET_TOPIC_LIST:
      handle_get_topic_list(client_fd);
      break;
    case AGNOCAST_CMD_GET_TOPIC_SUBSCRIBER_INFO:
      handle_get_topic_subscriber_info(client_fd, client_pid, payload);
      break;
    case AGNOCAST_CMD_GET_TOPIC_PUBLISHER_INFO:
      handle_get_topic_publisher_info(client_fd, client_pid, payload);
      break;
    case AGNOCAST_CMD_GET_NODE_SUBSCRIBER_TOPICS:
      handle_get_node_subscriber_topics(client_fd, client_pid, payload);
      break;
    case AGNOCAST_CMD_GET_NODE_PUBLISHER_TOPICS:
      handle_get_node_publisher_topics(client_fd, client_pid, payload);
      break;
    case AGNOCAST_CMD_SET_ROS2_SUBSCRIBER_NUM:
      handle_set_ros2_subscriber_num(client_fd, client_pid, payload);
      break;
    case AGNOCAST_CMD_SET_ROS2_PUBLISHER_NUM:
      handle_set_ros2_publisher_num(client_fd, client_pid, payload);
      break;
    case AGNOCAST_CMD_NOTIFY_BRIDGE_SHUTDOWN:
      handle_notify_bridge_shutdown(client_fd, client_pid);
      break;
    case AGNOCAST_CMD_ATTACH_SUBSCRIBER_CHANNEL:
      handle_attach_subscriber_channel(client_fd, client_pid, payload, recv_fd);
      break;
    case AGNOCAST_CMD_RESTORE_PROCESS:
      handle_restore_process(client_fd, client_pid, payload);
      break;
    case AGNOCAST_CMD_RESTORE_MAPPINGS:
      handle_restore_mappings(client_fd, client_pid, payload);
      break;
    case AGNOCAST_CMD_RESTORE_PUBLISHER:
      handle_restore_publisher(client_fd, client_pid, payload);
      break;
    case AGNOCAST_CMD_RESTORE_SUBSCRIBER:
      handle_restore_subscriber(client_fd, client_pid, payload, recv_fd);
      break;
    case AGNOCAST_CMD_RESTORE_ENTRIES:
      handle_restore_entries(client_fd, client_pid, payload);
      break;
    case AGNOCAST_CMD_RESTORE_DONE:
      handle_restore_done(client_fd, client_pid);
      break;
    case AGNOCAST_CMD_GET_RECOVERY_STATUS:
      handle_get_recovery_status(client_fd);
      break;
    case AGNOCAST_CMD_GET_INSTANCE: {
      GetInstanceResponse resp{};
      resp.instance = instance_;
      send_response(client_fd, 0, &resp, sizeof(resp));
      break;
    }
    case AGNOCAST_CMD_BIND_THREAD:
      handle_bind_thread(
        client_fd, client_pid, hdr.payload_size == sizeof(BindThreadRequest) ? payload : nullptr);
      break;
    default:
      send_response(client_fd, EINVAL);
      break;
  }
}

void CommandHandlers::handle_bind_thread(int fd, pid_t pid, const void * payload)
{
  if (payload == nullptr) {
    send_response(fd, EINVAL);
    return;
  }
  BindThreadRequest req{};
  memcpy(&req, payload, sizeof(req));
  thread_priority::Sched client;
  if (!thread_priority::read_thread(pid, req.tid, &client)) {
    send_response(fd, ESRCH);
    return;
  }
  // Without the variable the handler stays at the launch priority; the
  // answer says so (applied 0).
  thread_priority::Sched to = launch_sched_;
  uint32_t applied = 0;
  if (thread_priority::follow_enabled()) {
    const thread_priority::Sched want = thread_priority::cap(client, launch_sched_);
    if (thread_priority::apply_to_self(want)) {
      to = want;
      applied = 1;
    } else {
      fprintf(
        stderr, "agnocast_daemon: could not set the handler of pid=%d tid=%d to policy %d: %s\n",
        pid, req.tid, want.policy, strerror(errno));
    }
  }
  thread_priority::note_bound(to);
  BindThreadResponse resp{};
  resp.applied = applied;
  resp.policy = to.policy;
  resp.priority = to.priority;
  resp.nice = to.nice;
  send_response(fd, 0, &resp, sizeof(resp));
}

void CommandHandlers::handle_get_version(int fd)
{
  GetVersionResponse resp{};
  strncpy(resp.version, AGNOCAST_VERSION, sizeof(resp.version) - 1);
  send_response(fd, 0, &resp, sizeof(resp));
}

void CommandHandlers::handle_add_process(int fd, pid_t pid, const void * payload)
{
  if (!payload) {
    send_response(fd, EINVAL);
    return;
  }
  const auto * req = static_cast<const AddProcessRequest *>(payload);

  std::unique_lock glock(store_.global_mutex_);

  if (store_.find_process(pid)) {
    send_response(fd, EINVAL);
    return;
  }

  AddProcessResponse resp{};
  resp.unlink_daemon_exist = (get_process_num(store_) > 0);
  resp.performance_bridge_daemon_exist =
    has_alive_performance_bridge_manager(store_, req->domain_id);
  resp.discovery_agent_exist = false;

  if (req->is_performance_bridge_manager && resp.performance_bridge_daemon_exist) {
    send_response(fd, 0, &resp, sizeof(resp));
    return;
  }

  ProcessInfo proc;
  proc.exited = false;
  proc.is_performance_bridge_manager = req->is_performance_bridge_manager;
  proc.domain_id = req->domain_id;
  proc.pid = pid;
  proc.starttime = proc_starttime(pid);
  proc.mempool_entry = allocator_.assign_memory(pid);
  if (!proc.mempool_entry) {
    send_response(fd, ENOMEM);
    return;
  }

  resp.shm_addr = proc.mempool_entry->addr;
  resp.shm_size = allocator_.mempool_size_bytes();

  auto & inserted_proc = store_.proc_info_map_.emplace(pid, std::move(proc)).first->second;
  PERSIST(proc_put(inserted_proc));
  PERSIST(commit());
  // Before the reply: a client this process knows of is in the state file.
  // Written after global_mutex_ is released; the snapshot keeps the order.
  const StateSnapshot state = state_snapshot_locked();
  glock.unlock();
  write_state(state);
  send_response(fd, 0, &resp, sizeof(resp));
}

void CommandHandlers::handle_add_subscriber(
  int fd, pid_t pid, const void * payload, int notify_eventfd)
{
  if (!payload) {
    if (notify_eventfd >= 0) close(notify_eventfd);
    send_response(fd, EINVAL);
    return;
  }
  const auto * req = static_cast<const AddSubscriberRequest *>(payload);

  std::unique_lock glock(store_.global_mutex_);
  TopicWrapper * wrapper = store_.find_or_create_topic_for_process(pid, req->topic_name);

  SubscriberInfo * sub_info = nullptr;
  const int ret = insert_subscriber_info(
    wrapper, req->node_name, pid, req->qos_depth, req->qos_is_transient_local, req->qos_is_reliable,
    req->is_take_sub, req->ignore_local_publications, req->is_bridge, &sub_info);
  if (ret < 0) {
    if (notify_eventfd >= 0) close(notify_eventfd);
    send_response(fd, -ret);
    return;
  }

  // The daemon owns this descriptor from here on; it is closed when the
  // subscriber is removed or its process exits.
  sub_info->notify_eventfd = notify_eventfd;

  AddSubscriberResponse resp{};
  resp.subscriber_id = sub_info->id;
  resp.latest_received_entry_id = sub_info->latest_received_entry_id;
  strncpy(
    resp.mq_topic_name, notify_mq_topic_name(wrapper), AGNOCAST_PROTO_TOPIC_NAME_BUFFER_SIZE - 1);
  send_response(fd, 0, &resp, sizeof(resp));
}

void CommandHandlers::handle_add_publisher(int fd, pid_t pid, const void * payload)
{
  if (!payload) {
    send_response(fd, EINVAL);
    return;
  }
  const auto * req = static_cast<const AddPublisherRequest *>(payload);

  std::unique_lock glock(store_.global_mutex_);
  TopicWrapper * wrapper = store_.find_or_create_topic_for_process(pid, req->topic_name);

  PublisherInfo * pub_info = nullptr;
  const int ret = insert_publisher_info(
    wrapper, req->node_name, pid, req->qos_depth, req->qos_is_transient_local, req->is_bridge,
    &pub_info);
  if (ret < 0) {
    send_response(fd, -ret);
    return;
  }

  for (auto & [id, sub] : wrapper->topic.sub_info_map) {
    (void)id;
    sub.need_mmap_update = true;
  }

  AddPublisherResponse resp{};
  resp.publisher_id = pub_info->id;
  strncpy(
    resp.mq_topic_name, notify_mq_topic_name(wrapper), AGNOCAST_PROTO_TOPIC_NAME_BUFFER_SIZE - 1);
  send_response(fd, 0, &resp, sizeof(resp));
}

void CommandHandlers::handle_release_sub_ref(int fd, pid_t pid, const void * payload)
{
  if (!payload) {
    send_response(fd, EINVAL);
    return;
  }
  const auto * req = static_cast<const ReleaseSubRefRequest *>(payload);

  std::shared_lock glock(store_.global_mutex_);
  TopicWrapper * wrapper = store_.find_topic_for_process(pid, req->topic_name);
  if (!wrapper) {
    send_response(fd, EINVAL);
    return;
  }

  std::shared_lock tlock(wrapper->topic_rwsem);
  // After a restart, a reference the daemon rejected (see finish_recovery_locked)
  // may still be released: nothing to do, and no reason to fail the client.
  const bool after_recovery = recovery_.status.recovery_num > 0;
  EntryNode * en = find_message_entry(wrapper->topic, req->entry_id);
  if (!en) {
    send_response(fd, after_recovery ? 0 : EINVAL);
    return;
  }

  if (
    req->pubsub_id < 0 ||
    req->pubsub_id >= static_cast<int32_t>(AGNOCAST_PROTO_MAX_TOPIC_LOCAL_ID)) {
    send_response(fd, EINVAL);
    return;
  }

  if (!en->referencing_subscribers.test_and_clear(static_cast<size_t>(req->pubsub_id))) {
    send_response(fd, after_recovery ? 0 : EINVAL);
    return;
  }
  PERSIST(ref(*wrapper, *en, req->pubsub_id, false));

  send_response(fd, 0);
}

void CommandHandlers::handle_publish_msg(int fd, pid_t pid, const void * payload)
{
  if (!payload) {
    send_response(fd, EINVAL);
    return;
  }
  const auto * req = static_cast<const PublishMsgRequest *>(payload);

  std::shared_lock glock(store_.global_mutex_);
  TopicWrapper * wrapper = store_.find_topic_for_process(pid, req->topic_name);
  if (!wrapper) {
    send_response(fd, EINVAL);
    return;
  }

  std::unique_lock tlock(wrapper->topic_rwsem);
  AGNOCAST_DAEMON_BENCH_STAMP_WORK();

  PublisherInfo * pub_info = find_publisher_info(wrapper, req->publisher_id);
  if (!pub_info) {
    send_response(fd, EINVAL);
    return;
  }

  ProcessInfo * proc_info = store_.find_process(pub_info->pid);
  if (!proc_info) {
    send_response(fd, EINVAL);
    return;
  }

  const uint64_t mempool_start = proc_info->mempool_entry->addr;
  const uint64_t mempool_end = mempool_start + allocator_.mempool_size_bytes();
  if (req->msg_virtual_address < mempool_start || req->msg_virtual_address >= mempool_end) {
    send_response(fd, EINVAL);
    return;
  }

  PublishMsgResponse resp{};
  // A publish repeated after a daemon restart: the predecessor may have
  // committed it, and a subscriber that got it reported the entry.
  EntryNode * repeated = nullptr;
  int64_t prev_newest = -1;
  int64_t fresh_id = -1;
  if (!pub_info->pending_addrs.empty() && pub_info->pending_addrs.erase(req->msg_virtual_address)) {
    for (auto & [eid, en] : wrapper->topic.entries) {
      (void)eid;
      if (en.publisher_id == pub_info->id && en.msg_virtual_address == req->msg_virtual_address) {
        repeated = &en;
        break;
      }
    }
  }
  if (repeated != nullptr) {
    resp.entry_id = repeated->entry_id;
    fprintf(
      stderr, "agnocast_daemon: a repeated publish answered from entry %lld\n",
      static_cast<long long>(repeated->entry_id));
    std::lock_guard<std::mutex> rlock(recovery_mtx_);
    recovery_.status.dedup_publish_num++;
  } else {
    prev_newest = wrapper->topic.entries.empty() ? -1 : wrapper->topic.entries.rbegin()->first;
    const int64_t entry_id = wrapper->topic.current_entry_id++;
    fresh_id = entry_id;
    auto [it, inserted] = wrapper->topic.entries.try_emplace(entry_id);
    if (!inserted) {
      send_response(fd, EEXIST);
      return;
    }
    it->second.entry_id = entry_id;
    it->second.publisher_id = pub_info->id;
    it->second.msg_virtual_address = req->msg_virtual_address;
    resp.entry_id = entry_id;
    pub_info->entries_num++;
    PERSIST(counters(*wrapper));
    PERSIST(entry_put(*wrapper, it->second));
    if (fault_due("corrupt_reference")) {
      fprintf(stderr, "agnocast_daemon: fault point corrupt_reference reached\n");
      constexpr int32_t kBogus = AGNOCAST_PROTO_MAX_TOPIC_LOCAL_ID - 1;
      it->second.referencing_subscribers.test_and_set(kBogus);
      PERSIST(ref(*wrapper, it->second, kBogus, true));
    } else {
      check_references(wrapper);
    }
  }

  drain_release_rings(wrapper);
  int ret = release_msgs_to_meet_depth(wrapper, pub_info, &resp);
  if (ret < 0) {
    send_response(fd, -ret);
    return;
  }

  // Looked up again: releasing to meet a depth of 0 may have erased it.
  FreshEntry fresh{nullptr, prev_newest};
  if (fresh_id >= 0) fresh.en = find_message_entry(wrapper->topic, fresh_id);
  const FreshEntry * fresh_ptr = fresh.en != nullptr ? &fresh : nullptr;

  uint32_t subscriber_num = 0;
  t_notify_fds.clear();
  for (auto & [id, sub] : wrapper->topic.sub_info_map) {
    (void)id;
    if (sub.is_take_sub) continue;
    if (sub.ignore_local_publications && (sub.pid == pub_info->pid)) continue;
    resp.subscriber_ids[subscriber_num++] = sub.id;
    push_receive(wrapper, sub, store_, fresh_ptr);
    // A subscriber registered before the eventfd handshake has no descriptor;
    // it polls instead of being woken, so there is nothing to signal.
    if (sub.notify_eventfd >= 0) t_notify_fds.push_back(sub.notify_eventfd);
  }
  resp.subscriber_num = subscriber_num;

  // The entry is committed, so a woken subscriber will find it. Drop the topic
  // lock first so concurrent publishers on this topic are not blocked by the
  // notification.
  //
  // glock stays held, as a shared lock, for the whole notify: the descriptors
  // in t_notify_fds are owned by SubscriberInfo, and the two paths that close
  // them (handle_remove_subscriber, process_exit_cleanup) both take
  // global_mutex_ exclusively. Holding it shared keeps them out until the last
  // write(2) lands, without blocking any other publisher or receiver, all of
  // which take it shared too.
  PERSIST(commit());  // durable in topic order, before anyone is woken
  tlock.unlock();

  AGNOCAST_DAEMON_BENCH_STAMP_NOTIFY_BEGIN();
  notify_subscribers(t_notify_fds);
  AGNOCAST_DAEMON_BENCH_STAMP_NOTIFY_END();

  fault_point("publish_before_reply");
  send_response(fd, 0, &resp, sizeof(resp));
}

void CommandHandlers::handle_receive_msg(int fd, pid_t pid, const void * payload)
{
  if (!payload) {
    send_response(fd, EINVAL);
    return;
  }
  const auto * req = static_cast<const ReceiveMsgRequest *>(payload);

  std::shared_lock glock(store_.global_mutex_);
  TopicWrapper * wrapper = store_.find_topic_for_process(pid, req->topic_name);
  if (!wrapper) {
    send_response(fd, EINVAL);
    return;
  }

  std::shared_lock tlock(wrapper->topic_rwsem);
  AGNOCAST_DAEMON_BENCH_STAMP_WORK();

  SubscriberInfo * sub_info = find_subscriber_info(wrapper, req->subscriber_id);
  if (!sub_info) {
    send_response(fd, EINVAL);
    return;
  }

  ReceiveMsgResponse resp{};
  int ret = receive_msg_core(wrapper, sub_info, req->subscriber_id, &resp, store_);
  if (ret < 0) {
    send_response(fd, -ret);
    return;
  }

  if (!sub_info->need_mmap_update) {
    resp.pub_shm_num = 0;
  } else {
    ret = set_publisher_shm_info(
      wrapper, sub_info->pid, allocator_, resp.pub_shm_infos, AGNOCAST_PROTO_MAX_PUBLISHER_NUM,
      &resp.pub_shm_num, store_);
    if (ret < 0) {
      send_response(fd, -ret);
      return;
    }
    sub_info->need_mmap_update = false;
  }

  // Pushing resumes once this reply has caught the subscriber up. With
  // call_again set, the rest still has to come through the request.
  if (sub_info->channel && !resp.call_again) {
    std::lock_guard<CeilingMutex> lock(sub_info->channel->mtx);
    set_ipc_pending(*sub_info->channel, false);
  }
  fault_point("receive_before_reply");
  send_response(fd, 0, &resp, sizeof(resp));
}

void CommandHandlers::handle_take_msg(int fd, pid_t pid, const void * payload)
{
  if (!payload) {
    send_response(fd, EINVAL);
    return;
  }
  const auto * req = static_cast<const TakeMsgRequest *>(payload);

  std::shared_lock glock(store_.global_mutex_);
  TopicWrapper * wrapper = store_.find_topic_for_process(pid, req->topic_name);
  if (!wrapper) {
    send_response(fd, EINVAL);
    return;
  }

  std::shared_lock tlock(wrapper->topic_rwsem);
  SubscriberInfo * sub_info = find_subscriber_info(wrapper, req->subscriber_id);
  if (!sub_info) {
    send_response(fd, EINVAL);
    return;
  }
  // A queued release of the message about to be taken again must land first,
  // or allow_same_message would see the stale bit, skip re-referencing, and the
  // late release would then drop the reference the caller now holds.
  drain_release_ring(wrapper, *sub_info);

  TakeMsgResponse resp{};
  resp.addr = 0;
  resp.entry_id = -1;

  uint32_t searched_count = 0;
  EntryNode * candidate_en = nullptr;

  for (auto rit = wrapper->topic.entries.rbegin(); rit != wrapper->topic.entries.rend(); ++rit) {
    EntryNode & en = rit->second;
    if (searched_count >= sub_info->qos_depth) break;

    if (!req->allow_same_message && en.entry_id == sub_info->latest_received_entry_id) {
      break;
    }
    if (en.entry_id < sub_info->latest_received_entry_id) break;

    PublisherInfo * pub_info = find_publisher_info(wrapper, en.publisher_id);
    if (!pub_info) {
      send_response(fd, ENODATA);
      return;
    }

    ProcessInfo * proc_info = store_.find_process(pub_info->pid);
    if (!proc_info || proc_info->exited) continue;

    if (sub_info->ignore_local_publications && (sub_info->pid == pub_info->pid)) continue;

    candidate_en = &en;
    searched_count++;
  }

  if (candidate_en) {
    bool already_referenced = false;
    if (req->allow_same_message) {
      already_referenced =
        candidate_en->referencing_subscribers.test(static_cast<size_t>(req->subscriber_id));
    }
    if (!already_referenced) {
      const int ret = add_subscriber_reference(*candidate_en, req->subscriber_id);
      if (ret < 0) {
        send_response(fd, -ret);
        return;
      }
      PERSIST(ref(*wrapper, *candidate_en, req->subscriber_id, true));
    }
    resp.addr = candidate_en->msg_virtual_address;
    resp.entry_id = candidate_en->entry_id;
    resp.publisher_id = candidate_en->publisher_id;
    sub_info->latest_received_entry_id = resp.entry_id;
    PERSIST(sub_cursor(*wrapper, *sub_info));
  }

  if (!sub_info->need_mmap_update) {
    resp.pub_shm_num = 0;
    send_response(fd, 0, &resp, sizeof(resp));
    return;
  }

  const int ret = set_publisher_shm_info(
    wrapper, sub_info->pid, allocator_, resp.pub_shm_infos, AGNOCAST_PROTO_MAX_PUBLISHER_NUM,
    &resp.pub_shm_num, store_);
  if (ret < 0) {
    send_response(fd, -ret);
    return;
  }
  sub_info->need_mmap_update = false;
  send_response(fd, 0, &resp, sizeof(resp));
}

void CommandHandlers::handle_get_subscriber_num(int fd, pid_t pid, const void * payload)
{
  if (!payload) {
    send_response(fd, EINVAL);
    return;
  }
  const auto * req = static_cast<const GetSubscriberNumRequest *>(payload);

  GetSubscriberNumResponse resp{};

  std::shared_lock glock(store_.global_mutex_);
  TopicWrapper * wrapper = store_.find_topic_for_process(pid, req->topic_name);
  if (!wrapper) {
    send_response(fd, 0, &resp, sizeof(resp));
    return;
  }

  std::shared_lock tlock(wrapper->topic_rwsem);
  for (const auto & [id, sub] : wrapper->topic.sub_info_map) {
    (void)id;
    if (sub.is_bridge) resp.a2r_bridge_exist = true;
    if (sub.pid == pid) {
      resp.same_process_subscriber_num++;
    } else {
      resp.other_process_subscriber_num++;
    }
  }
  for (const auto & [id, pub] : wrapper->topic.pub_info_map) {
    (void)id;
    if (pub.is_bridge) {
      resp.r2a_bridge_exist = true;
      break;
    }
  }
  resp.ros2_subscriber_num = wrapper->topic.ros2_subscriber_num;
  send_response(fd, 0, &resp, sizeof(resp));
}

void CommandHandlers::handle_get_exit_process(int fd)
{
  pid_t global_pid = -1;
  uint32_t committed_count = 0;

  GetExitProcessResponse resp{};
  resp.pid = -1;
  resp.daemon_should_exit = false;

  {
    std::unique_lock glock(store_.global_mutex_);
    for (auto & [pid, proc] : store_.proc_info_map_) {
      if (!proc.exited || proc.cleaning) continue;

      global_pid = pid;
      resp.pid = pid;

      committed_count = 0;
      for (const auto & entry : proc.exit_subscriptions) {
        if (committed_count >= AGNOCAST_PROTO_MAX_SUBSCRIPTION_NUM_PER_PROCESS) break;
        auto & out = resp.subscription_mq_infos[committed_count++];
        strncpy(
          out.topic_name, entry.topic_name.c_str(), AGNOCAST_PROTO_TOPIC_NAME_BUFFER_SIZE - 1);
        out.subscriber_id = entry.subscriber_id;
      }
      resp.subscription_mq_info_num = committed_count;
      break;
    }
  }

  // Commit phase (mirrors agnocast_commit_exit_process).
  {
    std::unique_lock glock(store_.global_mutex_);
    if (global_pid >= 0) {
      auto it = store_.proc_info_map_.find(global_pid);
      if (it != store_.proc_info_map_.end()) {
        auto & proc = it->second;
        if (committed_count > 0) {
          proc.exit_subscriptions.erase(
            proc.exit_subscriptions.begin(),
            proc.exit_subscriptions.begin() +
              std::min(committed_count, static_cast<uint32_t>(proc.exit_subscriptions.size())));
        }
        if (proc.exit_subscriptions.empty()) {
          store_.proc_info_map_.erase(it);
        }
      }
    }
    resp.daemon_should_exit = store_.proc_info_map_.empty();
  }

  send_response(fd, 0, &resp, sizeof(resp));
}

void CommandHandlers::handle_get_subscriber_qos(int fd, pid_t pid, const void * payload)
{
  if (!payload) {
    send_response(fd, EINVAL);
    return;
  }
  const auto * req = static_cast<const GetSubscriberQosRequest *>(payload);

  std::shared_lock glock(store_.global_mutex_);
  TopicWrapper * wrapper = store_.find_topic_for_process(pid, req->topic_name);
  if (!wrapper) {
    send_response(fd, EINVAL);
    return;
  }

  std::shared_lock tlock(wrapper->topic_rwsem);
  SubscriberInfo * sub = find_subscriber_info(wrapper, req->subscriber_id);
  if (!sub) {
    send_response(fd, EINVAL);
    return;
  }

  GetSubscriberQosResponse resp{};
  resp.depth = sub->qos_depth;
  resp.is_transient_local = sub->qos_is_transient_local;
  resp.is_reliable = sub->qos_is_reliable;
  send_response(fd, 0, &resp, sizeof(resp));
}

void CommandHandlers::handle_get_publisher_qos(int fd, pid_t pid, const void * payload)
{
  if (!payload) {
    send_response(fd, EINVAL);
    return;
  }
  const auto * req = static_cast<const GetPublisherQosRequest *>(payload);

  std::shared_lock glock(store_.global_mutex_);
  TopicWrapper * wrapper = store_.find_topic_for_process(pid, req->topic_name);
  if (!wrapper) {
    send_response(fd, EINVAL);
    return;
  }

  std::shared_lock tlock(wrapper->topic_rwsem);
  PublisherInfo * pub = find_publisher_info(wrapper, req->publisher_id);
  if (!pub) {
    send_response(fd, EINVAL);
    return;
  }

  GetPublisherQosResponse resp{};
  resp.depth = pub->qos_depth;
  resp.is_transient_local = pub->qos_is_transient_local;
  send_response(fd, 0, &resp, sizeof(resp));
}

void CommandHandlers::handle_add_bridge(int fd, pid_t pid, const void * payload)
{
  if (!payload) {
    send_response(fd, EINVAL);
    return;
  }
  const auto * req = static_cast<const AddBridgeRequest *>(payload);

  std::unique_lock glock(store_.global_mutex_);
  BridgeInfo * existing = find_bridge_info(store_, req->topic_name);

  AddBridgeResponse resp{};
  if (existing) {
    if (existing->pid != pid) {
      resp.pid = existing->pid;
      resp.has_r2a = existing->has_r2a;
      resp.has_a2r = existing->has_a2r;
      send_response(fd, EEXIST, &resp, sizeof(resp));
      return;
    }
    if (req->is_r2a) {
      existing->has_r2a = true;
    } else {
      existing->has_a2r = true;
    }
    resp.pid = existing->pid;
    resp.has_r2a = existing->has_r2a;
    resp.has_a2r = existing->has_a2r;
    send_response(fd, 0, &resp, sizeof(resp));
    return;
  }

  BridgeInfo br;
  br.topic_name = req->topic_name;
  br.pid = pid;
  br.has_r2a = req->is_r2a;
  br.has_a2r = !req->is_r2a;
  resp.pid = pid;
  resp.has_r2a = br.has_r2a;
  resp.has_a2r = br.has_a2r;
  store_.bridge_map_.emplace(req->topic_name, std::move(br));
  send_response(fd, 0, &resp, sizeof(resp));
}

void CommandHandlers::handle_remove_bridge(int fd, pid_t pid, const void * payload)
{
  if (!payload) {
    send_response(fd, EINVAL);
    return;
  }
  const auto * req = static_cast<const RemoveBridgeRequest *>(payload);

  std::unique_lock glock(store_.global_mutex_);
  BridgeInfo * br = find_bridge_info(store_, req->topic_name);
  if (!br) {
    send_response(fd, ENOENT);
    return;
  }
  if (br->pid != pid) {
    send_response(fd, EPERM);
    return;
  }

  if (req->is_r2a) {
    br->has_r2a = false;
  } else {
    br->has_a2r = false;
  }

  if (!br->has_r2a && !br->has_a2r) {
    store_.bridge_map_.erase(req->topic_name);
  }
  send_response(fd, 0);
}

void CommandHandlers::handle_get_publisher_num(int fd, pid_t pid, const void * payload)
{
  if (!payload) {
    send_response(fd, EINVAL);
    return;
  }
  const auto * req = static_cast<const GetPublisherNumRequest *>(payload);

  GetPublisherNumResponse resp{};

  std::shared_lock glock(store_.global_mutex_);
  TopicWrapper * wrapper = store_.find_topic_for_process(pid, req->topic_name);
  if (!wrapper) {
    send_response(fd, 0, &resp, sizeof(resp));
    return;
  }

  std::shared_lock tlock(wrapper->topic_rwsem);
  resp.publisher_num = static_cast<uint32_t>(wrapper->topic.pub_info_map.size());
  resp.ros2_publisher_num = wrapper->topic.ros2_publisher_num;
  for (const auto & [id, pub] : wrapper->topic.pub_info_map) {
    (void)id;
    if (pub.is_bridge) {
      resp.r2a_bridge_exist = true;
      break;
    }
  }
  for (const auto & [id, sub] : wrapper->topic.sub_info_map) {
    (void)id;
    if (sub.is_bridge) {
      resp.a2r_bridge_exist = true;
      break;
    }
  }
  send_response(fd, 0, &resp, sizeof(resp));
}

void CommandHandlers::handle_remove_subscriber(int fd, pid_t pid, const void * payload)
{
  if (!payload) {
    send_response(fd, EINVAL);
    return;
  }
  const auto * req = static_cast<const RemoveSubscriberRequest *>(payload);

  std::unique_lock glock(store_.global_mutex_);
  TopicWrapper * wrapper = store_.find_topic_for_process(pid, req->topic_name);
  if (!wrapper) {
    send_response(fd, EINVAL);
    return;
  }

  std::unique_lock tlock(wrapper->topic_rwsem);
  SubscriberInfo * sub_info = find_subscriber_info(wrapper, req->subscriber_id);
  if (!sub_info) {
    send_response(fd, ENODATA);
    return;
  }

  if (sub_info->notify_eventfd >= 0) close(sub_info->notify_eventfd);
  // The cleanup below frees entries no one references, so the other
  // subscribers' queued releases have to be in the bits first.
  drain_release_rings(wrapper);
  PERSIST(sub_del(*wrapper, *sub_info));
  wrapper->topic.sub_info_map.erase(req->subscriber_id);
  cleanup_unreferenced_entries_from_exited_publishers(wrapper, req->subscriber_id, store_);
  try_remove_empty_topic(store_, TopicKey{req->topic_name, store_.get_process_domain_id(pid)});
  send_response(fd, 0);
}

void CommandHandlers::handle_remove_publisher(int fd, pid_t pid, const void * payload)
{
  if (!payload) {
    send_response(fd, EINVAL);
    return;
  }
  const auto * req = static_cast<const RemovePublisherRequest *>(payload);

  std::unique_lock glock(store_.global_mutex_);
  TopicWrapper * wrapper = store_.find_topic_for_process(pid, req->topic_name);
  if (!wrapper) {
    send_response(fd, EINVAL);
    return;
  }

  std::unique_lock tlock(wrapper->topic_rwsem);
  PublisherInfo * pub_info = find_publisher_info(wrapper, req->publisher_id);
  if (!pub_info) {
    send_response(fd, ENODATA);
    return;
  }

  drain_release_rings(wrapper);
  std::vector<int64_t> to_remove;
  for (auto & [entry_id, en] : wrapper->topic.entries) {
    if (en.publisher_id != req->publisher_id) continue;
    if (!is_referenced(en)) {
      to_remove.push_back(entry_id);
    }
  }
  for (int64_t eid : to_remove) {
    PERSIST(entry_del(*wrapper, wrapper->topic.entries.at(eid)));
    wrapper->topic.entries.erase(eid);
    pub_info->entries_num--;
  }

  if (pub_info->entries_num == 0) {
    PERSIST(pub_del(*wrapper, *pub_info));
    wrapper->topic.pub_info_map.erase(req->publisher_id);
  }
  try_remove_empty_topic(store_, TopicKey{req->topic_name, store_.get_process_domain_id(pid)});
  send_response(fd, 0);
}

void CommandHandlers::handle_check_and_request_bridge_shutdown(int fd, pid_t pid)
{
  CheckAndRequestBridgeShutdownResponse resp{};

  std::unique_lock glock(store_.global_mutex_);
  ProcessInfo * proc = store_.find_process(pid);
  const uint32_t domain_id = proc ? proc->domain_id : 0;
  if (get_process_num_in_domain(store_, domain_id) <= 1) {
    if (proc) proc->is_performance_bridge_manager = false;
    resp.should_shutdown = true;
  } else {
    resp.should_shutdown = false;
  }
  send_response(fd, 0, &resp, sizeof(resp));
}

void CommandHandlers::handle_get_topic_list(int fd)
{
  auto resp = std::make_unique<GetTopicListResponse>();
  std::memset(resp.get(), 0, sizeof(*resp));

  std::shared_lock glock(store_.global_mutex_);
  for (const auto & [key, wrapper] : store_.topic_map_) {
    (void)wrapper;
    if (resp->topic_num >= AGNOCAST_PROTO_MAX_TOPIC_NUM) {
      send_response(fd, ENOBUFS);
      return;
    }
    strncpy(
      resp->topic_names[resp->topic_num], key.name.c_str(),
      AGNOCAST_PROTO_TOPIC_NAME_BUFFER_SIZE - 1);
    resp->topic_num++;
  }
  send_response(fd, 0, resp.get(), packed_topic_list_bytes(resp->topic_num));
}

void CommandHandlers::handle_get_topic_subscriber_info(int fd, pid_t pid, const void * payload)
{
  if (!payload) {
    send_response(fd, EINVAL);
    return;
  }
  const auto * req = static_cast<const GetTopicSubscriberInfoRequest *>(payload);

  auto resp = std::make_unique<GetTopicSubscriberInfoResponse>();
  std::memset(resp.get(), 0, sizeof(*resp));

  std::shared_lock glock(store_.global_mutex_);
  TopicWrapper * wrapper = store_.find_topic_for_process(pid, req->topic_name);
  if (!wrapper) {
    send_response(fd, 0, resp.get(), packed_topic_info_bytes(0));
    return;
  }

  std::shared_lock tlock(wrapper->topic_rwsem);
  if (wrapper->topic.sub_info_map.size() > AGNOCAST_PROTO_MAX_SUBSCRIBER_NUM) {
    send_response(fd, ENOBUFS);
    return;
  }

  uint32_t idx = 0;
  for (const auto & [id, sub] : wrapper->topic.sub_info_map) {
    (void)id;
    auto & e = resp->entries[idx++];
    strncpy(e.node_name, sub.node_name.c_str(), AGNOCAST_PROTO_NODE_NAME_BUFFER_SIZE - 1);
    e.qos_depth = sub.qos_depth;
    e.qos_is_transient_local = sub.qos_is_transient_local;
    e.qos_is_reliable = sub.qos_is_reliable;
    e.is_bridge = sub.is_bridge;
  }
  resp->entry_num = idx;
  send_response(fd, 0, resp.get(), packed_topic_info_bytes(idx));
}

void CommandHandlers::handle_get_topic_publisher_info(int fd, pid_t pid, const void * payload)
{
  if (!payload) {
    send_response(fd, EINVAL);
    return;
  }
  const auto * req = static_cast<const GetTopicPublisherInfoRequest *>(payload);

  auto resp = std::make_unique<GetTopicPublisherInfoResponse>();
  std::memset(resp.get(), 0, sizeof(*resp));

  std::shared_lock glock(store_.global_mutex_);
  TopicWrapper * wrapper = store_.find_topic_for_process(pid, req->topic_name);
  if (!wrapper) {
    send_response(fd, 0, resp.get(), packed_topic_info_bytes(0));
    return;
  }

  std::shared_lock tlock(wrapper->topic_rwsem);
  if (wrapper->topic.pub_info_map.size() > AGNOCAST_PROTO_MAX_PUBLISHER_NUM) {
    send_response(fd, ENOBUFS);
    return;
  }

  uint32_t idx = 0;
  for (const auto & [id, pub] : wrapper->topic.pub_info_map) {
    (void)id;
    auto & e = resp->entries[idx++];
    strncpy(e.node_name, pub.node_name.c_str(), AGNOCAST_PROTO_NODE_NAME_BUFFER_SIZE - 1);
    e.qos_depth = pub.qos_depth;
    e.qos_is_transient_local = pub.qos_is_transient_local;
    e.qos_is_reliable = false;
    e.is_bridge = pub.is_bridge;
  }
  resp->entry_num = idx;
  send_response(fd, 0, resp.get(), packed_topic_info_bytes(idx));
}

void CommandHandlers::handle_get_node_subscriber_topics(int fd, pid_t pid, const void * payload)
{
  if (!payload) {
    send_response(fd, EINVAL);
    return;
  }
  const auto * req = static_cast<const GetNodeSubscriberTopicsRequest *>(payload);

  GetNodeTopicsResponse resp{};
  resp.topic_num = 0;

  std::shared_lock glock(store_.global_mutex_);
  for (const auto & [key, wrapper_ptr] : store_.topic_map_) {
    TopicWrapper * wrapper = wrapper_ptr.get();
    std::shared_lock tlock(wrapper->topic_rwsem);
    bool found = false;
    for (const auto & [id, sub] : wrapper->topic.sub_info_map) {
      (void)id;
      if (sub.node_name == req->node_name) {
        found = true;
        break;
      }
    }
    tlock.unlock();

    if (!found) continue;
    if (resp.topic_num >= AGNOCAST_PROTO_MAX_TOPIC_NUM) {
      send_response(fd, ENOBUFS);
      return;
    }
    strncpy(
      resp.topic_names[resp.topic_num], key.name.c_str(),
      AGNOCAST_PROTO_TOPIC_NAME_BUFFER_SIZE - 1);
    resp.topic_num++;
  }
  send_response(fd, 0, &resp, packed_topic_list_bytes(resp.topic_num));
}

void CommandHandlers::handle_get_node_publisher_topics(int fd, pid_t pid, const void * payload)
{
  if (!payload) {
    send_response(fd, EINVAL);
    return;
  }
  const auto * req = static_cast<const GetNodePublisherTopicsRequest *>(payload);

  GetNodeTopicsResponse resp{};
  resp.topic_num = 0;

  std::shared_lock glock(store_.global_mutex_);
  for (const auto & [key, wrapper_ptr] : store_.topic_map_) {
    TopicWrapper * wrapper = wrapper_ptr.get();
    std::shared_lock tlock(wrapper->topic_rwsem);
    bool found = false;
    for (const auto & [id, pub] : wrapper->topic.pub_info_map) {
      (void)id;
      if (pub.node_name == req->node_name) {
        found = true;
        break;
      }
    }
    tlock.unlock();

    if (!found) continue;
    if (resp.topic_num >= AGNOCAST_PROTO_MAX_TOPIC_NUM) {
      send_response(fd, ENOBUFS);
      return;
    }
    strncpy(
      resp.topic_names[resp.topic_num], key.name.c_str(),
      AGNOCAST_PROTO_TOPIC_NAME_BUFFER_SIZE - 1);
    resp.topic_num++;
  }
  send_response(fd, 0, &resp, packed_topic_list_bytes(resp.topic_num));
}

void CommandHandlers::handle_set_ros2_subscriber_num(int fd, pid_t pid, const void * payload)
{
  if (!payload) {
    send_response(fd, EINVAL);
    return;
  }
  const auto * req = static_cast<const SetRos2SubscriberNumRequest *>(payload);

  std::shared_lock glock(store_.global_mutex_);
  TopicWrapper * wrapper = store_.find_topic_for_process(pid, req->topic_name);
  if (!wrapper) {
    send_response(fd, ENOENT);
    return;
  }

  std::unique_lock tlock(wrapper->topic_rwsem);
  wrapper->topic.ros2_subscriber_num = req->ros2_subscriber_num;
  send_response(fd, 0);
}

void CommandHandlers::handle_set_ros2_publisher_num(int fd, pid_t pid, const void * payload)
{
  if (!payload) {
    send_response(fd, EINVAL);
    return;
  }
  const auto * req = static_cast<const SetRos2PublisherNumRequest *>(payload);

  std::shared_lock glock(store_.global_mutex_);
  TopicWrapper * wrapper = store_.find_topic_for_process(pid, req->topic_name);
  if (!wrapper) {
    send_response(fd, ENOENT);
    return;
  }

  std::unique_lock tlock(wrapper->topic_rwsem);
  wrapper->topic.ros2_publisher_num = req->ros2_publisher_num;
  send_response(fd, 0);
}

void CommandHandlers::handle_notify_bridge_shutdown(int fd, pid_t pid)
{
  std::unique_lock glock(store_.global_mutex_);
  ProcessInfo * proc = store_.find_process(pid);
  if (proc) proc->is_performance_bridge_manager = false;
  send_response(fd, 0);
}

void CommandHandlers::handle_attach_subscriber_channel(
  int fd, pid_t pid, const void * payload, int channel_fd)
{
  // Owns channel_fd on every path: the mapping, once made, does not need it.
  struct FdCloser
  {
    int fd;
    ~FdCloser()
    {
      if (fd >= 0) close(fd);
    }
  } closer{channel_fd};

  if (!payload || channel_fd < 0) {
    send_response(fd, EINVAL);
    return;
  }
  const auto * req = static_cast<const AttachSubscriberChannelRequest *>(payload);

  constexpr size_t kChannelSize = sizeof(AgnocastSubscriberChannel);
  struct stat st
  {
  };
  if (fstat(channel_fd, &st) < 0 || st.st_size != static_cast<off_t>(kChannelSize)) {
    send_response(fd, EINVAL);
    return;
  }
  const int seals = fcntl(channel_fd, F_GET_SEALS);
  if (seals < 0 || (seals & F_SEAL_SHRINK) == 0) {
    send_response(fd, EPERM);
    return;
  }

  void * mapped = mmap(nullptr, kChannelSize, PROT_READ | PROT_WRITE, MAP_SHARED, channel_fd, 0);
  if (mapped == MAP_FAILED) {
    send_response(fd, errno);
    return;
  }
  auto channel =
    std::make_unique<SubscriberChannel>(static_cast<AgnocastSubscriberChannel *>(mapped));
  if (__atomic_load_n(&channel->shm->magic, __ATOMIC_ACQUIRE) != AGNOCAST_SUB_CHANNEL_MAGIC) {
    send_response(fd, EINVAL);
    return;
  }

  std::shared_lock glock(store_.global_mutex_);
  TopicWrapper * wrapper = store_.find_topic_for_process(pid, req->topic_name);
  if (!wrapper) {
    send_response(fd, EINVAL);
    return;
  }

  std::unique_lock tlock(wrapper->topic_rwsem);
  SubscriberInfo * sub_info = find_subscriber_info(wrapper, req->subscriber_id);
  if (!sub_info) {
    send_response(fd, ENODATA);
    return;
  }
  if (sub_info->pid != pid) {
    send_response(fd, EPERM);
    return;
  }
  if (sub_info->channel) {
    send_response(fd, EEXIST);
    return;
  }

  sub_info->channel = std::move(channel);
  {
    std::lock_guard<CeilingMutex> channel_lock(sub_info->channel->mtx);
    set_ipc_pending(*sub_info->channel, true);
  }
  send_response(fd, 0);
}

// In three steps, so that an exiting process holds global_mutex_ exclusively
// only for what changes the maps: marking it exited, and at the end removing
// what it left empty. The topics are cleaned in between under the shared
// global_mutex_, one topic lock at a time, so publishing and receiving on the
// other topics go on meanwhile. Throughout, the process is marked cleaning:
// GET_EXIT_PROCESS does not reap it before the last step, and the recovery
// passes over it (it is exited).
void CommandHandlers::process_exit_cleanup(pid_t pid)
{
  {
    std::unique_lock glock(store_.global_mutex_);
    if (!exit_begin_locked(pid)) return;
  }

  std::vector<ExitSubscriptionEntry> exit_subscriptions;
  std::vector<TopicKey> emptied;
  {
    std::shared_lock glock(store_.global_mutex_);
    for (auto & [key, wrapper_ptr] : store_.topic_map_) {
      exit_topic_locked(*wrapper_ptr, key, pid, &exit_subscriptions, &emptied);
    }
  }

  std::vector<ExitSubscriptionEntry> unlink_subscriptions;
  StateSnapshot state;
  {
    std::unique_lock glock(store_.global_mutex_);
    exit_finish_locked(pid, exit_subscriptions, emptied, &unlink_subscriptions);
    state = state_snapshot_locked();
  }
  write_state(state);

  unlink_posix_resources_for_exit(pid, unlink_subscriptions);
  forget_restoring_client(pid);
}

bool CommandHandlers::exit_cleanup_locked(
  pid_t pid, std::vector<ExitSubscriptionEntry> * unlink_subscriptions)
{
  if (!exit_begin_locked(pid)) return false;
  std::vector<ExitSubscriptionEntry> exit_subscriptions;
  std::vector<TopicKey> emptied;
  for (auto & [key, wrapper_ptr] : store_.topic_map_) {
    exit_topic_locked(*wrapper_ptr, key, pid, &exit_subscriptions, &emptied);
  }
  exit_finish_locked(pid, exit_subscriptions, emptied, unlink_subscriptions);
  return true;
}

bool CommandHandlers::exit_begin_locked(pid_t pid)
{
  ProcessInfo * proc_info = store_.find_process(pid);
  if (!proc_info || proc_info->cleaning) return false;
  proc_info->exited = true;
  proc_info->cleaning = true;
  PERSIST(proc_del(*proc_info));
  PERSIST(commit());
  return true;
}

void CommandHandlers::exit_topic_locked(
  TopicWrapper & topic, const TopicKey & key, pid_t pid,
  std::vector<ExitSubscriptionEntry> * exit_subscriptions, std::vector<TopicKey> * emptied)
{
  TopicWrapper * wrapper = &topic;
  std::unique_lock tlock(wrapper->topic_rwsem);
  drain_release_rings(wrapper);

  // Publisher exit cleanup
  std::vector<int32_t> pubs_to_remove;
  for (auto & [pub_id, pub_info] : wrapper->topic.pub_info_map) {
    if (pub_info.pid != pid) continue;

    std::vector<int64_t> entries_to_remove;
    for (auto & [entry_id, en] : wrapper->topic.entries) {
      if (en.publisher_id != pub_id) continue;
      if (!is_referenced(en)) entries_to_remove.push_back(entry_id);
    }
    for (int64_t eid : entries_to_remove) {
      PERSIST(entry_del(*wrapper, wrapper->topic.entries.at(eid)));
      wrapper->topic.entries.erase(eid);
      pub_info.entries_num--;
    }
    if (pub_info.entries_num == 0) pubs_to_remove.push_back(pub_id);
  }
  for (int32_t pub_id : pubs_to_remove) {
    PERSIST(pub_del(*wrapper, wrapper->topic.pub_info_map.at(pub_id)));
    wrapper->topic.pub_info_map.erase(pub_id);
  }

  // Subscriber exit cleanup
  std::vector<int32_t> subs_to_remove;
  for (auto & [sub_id, sub_info] : wrapper->topic.sub_info_map) {
    if (sub_info.pid != pid) continue;
    ExitSubscriptionEntry entry;
    entry.topic_name = key.name;
    entry.subscriber_id = sub_id;
    exit_subscriptions->push_back(std::move(entry));
    subs_to_remove.push_back(sub_id);
  }
  for (int32_t sub_id : subs_to_remove) {
    if (SubscriberInfo * dying = find_subscriber_info(wrapper, sub_id);
        dying != nullptr && dying->notify_eventfd >= 0) {
      close(dying->notify_eventfd);
    }
    PERSIST(sub_del(*wrapper, wrapper->topic.sub_info_map.at(sub_id)));
    wrapper->topic.sub_info_map.erase(sub_id);
    cleanup_unreferenced_entries_from_exited_publishers(wrapper, sub_id, store_);
  }

  // Removed in the last step, which can change the map. Another process may
  // join the topic before then; the last step checks again.
  if (wrapper->topic.pub_info_map.empty() && wrapper->topic.sub_info_map.empty()) {
    emptied->push_back(key);
  }
  // One topic is one step: a crash leaves whole topics cleaned up.
  PERSIST(commit());
}

void CommandHandlers::exit_finish_locked(
  pid_t pid, const std::vector<ExitSubscriptionEntry> & exit_subscriptions,
  const std::vector<TopicKey> & emptied, std::vector<ExitSubscriptionEntry> * unlink_subscriptions)
{
  for (const auto & key : emptied) try_remove_empty_topic(store_, key);

  std::vector<std::string> bridges_to_remove;
  for (auto & [name, br] : store_.bridge_map_) {
    if (br.pid == pid) bridges_to_remove.push_back(name);
  }
  for (const auto & name : bridges_to_remove) {
    store_.bridge_map_.erase(name);
  }

  ProcessInfo * proc_info = store_.find_process(pid);
  if (proc_info != nullptr) {
    for (const auto & entry : exit_subscriptions) {
      if (proc_info->exit_subscriptions.size() >= AGNOCAST_PROTO_MAX_SUBSCRIPTION_NUM_PER_PROCESS) {
        break;
      }
      proc_info->exit_subscriptions.push_back(entry);
    }
    proc_info->cleaning = false;
    allocator_.free_memory(pid);
    // Snapshot for POSIX unlink after releasing metadata locks.
    *unlink_subscriptions = proc_info->exit_subscriptions;
  }
  PERSIST(commit());
}

void CommandHandlers::on_client_disconnect(pid_t client_pid)
{
  process_exit_cleanup(client_pid);
}

// ============================================================
// Daemon restart recovery (see protocol.h)
// ============================================================

CommandHandlers::~CommandHandlers()
{
  {
    std::lock_guard<std::mutex> lock(recovery_mtx_);
    stop_watchdog_ = true;
  }
  recovery_cv_.notify_all();
  if (watchdog_.joinable()) watchdog_.join();
  if (sink_ && persist::g_sink == sink_.get()) {
    fprintf(
      stderr, "agnocast_daemon: wrote %llu bytes of persisted metadata\n",
      static_cast<unsigned long long>(sink_->bytes_written()));
    persist::g_sink = nullptr;
  }
}

CommandHandlers::StateSnapshot CommandHandlers::state_snapshot_locked()
{
  StateSnapshot snap;
  if (state_path_.empty()) return snap;
  snap.seq = ++state_seq_;
  for (const auto & [pid, proc] : store_.proc_info_map_) {
    if (!proc.exited)
      snap.content += std::to_string(pid) + " " + std::to_string(proc.starttime) + "\n";
  }
  // Clients of a predecessor that have not settled yet stay listed, so a
  // daemon that crashes during the grace period still waits for them.
  std::lock_guard<std::mutex> lock(recovery_mtx_);
  for (const auto & [pid, starttime] : recovery_.expected) {
    if (store_.proc_info_map_.count(pid) == 0) {
      snap.content += std::to_string(pid) + " " + std::to_string(starttime) + "\n";
    }
  }
  return snap;
}

void CommandHandlers::write_state(const StateSnapshot & snap)
{
  if (snap.seq == 0) return;
  std::lock_guard<CeilingMutex> lock(state_file_mtx_);
  // A newer snapshot is on disk already: it holds whatever this one did that
  // is still true.
  if (snap.seq <= state_written_seq_) return;
  const std::string tmp = state_path_ + ".tmp";
  {
    std::ofstream ofs(tmp, std::ios::trunc);
    if (!ofs) {
      fprintf(stderr, "agnocast_daemon: cannot write %s: %s\n", tmp.c_str(), strerror(errno));
      return;
    }
    ofs << snap.content;
  }
  if (rename(tmp.c_str(), state_path_.c_str()) != 0) {
    fprintf(
      stderr, "agnocast_daemon: cannot replace %s: %s\n", state_path_.c_str(), strerror(errno));
    return;
  }
  state_written_seq_ = snap.seq;
}

void CommandHandlers::persist_state_locked()
{
  write_state(state_snapshot_locked());
}

size_t CommandHandlers::begin_recovery(const std::string & state_path)
{
  std::unique_lock glock(store_.global_mutex_);
  state_path_ = state_path;

  // A (persistent region) or B (redo log): load what was persisted first.
  // The clients still restore, to hand over their descriptors and to
  // reconcile what they own (their receive position, the pushes they had not
  // taken yet) with what the daemon persisted.
  int64_t load_ns = 0;
  {
    const char * v = std::getenv("AGNOCAST_DAEMON_PERSIST");
    if (v == nullptr || std::strcmp(v, "0") != 0) sink_ = persist::make_sink();
  }
  if (sink_) {
    const int64_t t0 = monotonic_ns();
    persisted_ = sink_->load(store_, allocator_);
    load_ns = monotonic_ns() - t0;
    persist::g_sink = sink_.get();
    if (persisted_) {
      fprintf(
        stderr, "agnocast_daemon: loaded the persisted metadata in %.3f ms (%zu processes)\n",
        static_cast<double>(load_ns) / 1e6, store_.proc_info_map_.size());
    }
  }

  std::unordered_map<pid_t, uint64_t> alive;
  std::ifstream ifs(state_path_);
  long long pid = 0;
  unsigned long long starttime = 0;
  while (ifs >> pid >> starttime) {
    if (pid > 0 && pid != getpid() && proc_alive(static_cast<pid_t>(pid), starttime)) {
      alive[static_cast<pid_t>(pid)] = starttime;
    }
  }

  // Persisted processes that are gone get the exit cleanup they missed.
  if (persisted_) {
    std::vector<pid_t> gone;
    for (const auto & [p, proc] : store_.proc_info_map_) {
      if (!proc.exited && alive.count(p) == 0) gone.push_back(p);
    }
    for (const pid_t p : gone) {
      std::vector<ExitSubscriptionEntry> unlink;
      exit_cleanup_locked(p, &unlink);
      unlink_posix_resources_for_exit(p, unlink);
    }
  }

  std::lock_guard<std::mutex> lock(recovery_mtx_);
  recovery_.status.load_ns = load_ns;
  if (alive.empty()) {
    const int64_t kept_load_ns = load_ns;
    recovery_ = Recovery{};
    recovery_.status.load_ns = kept_load_ns;
  } else {
    recovery_.expected = alive;
    recovery_.begin_ns = monotonic_ns();
    recovery_.status.recovering = 1;
    recovery_.status.expected_num = static_cast<uint32_t>(alive.size());
    recovery_.status.recovery_num = 1;
    recovering_.store(true, std::memory_order_release);
    watchdog_ = std::thread([this] { recovery_watchdog_main(); });
    fprintf(
      stderr, "agnocast_daemon: %zu client(s) of a previous daemon are alive; waiting for them\n",
      alive.size());
  }
  // Rewrite the file now: dead predecessors' clients must not be waited for
  // by a later daemon.
  recovery_mtx_.unlock();
  persist_state_locked();
  recovery_mtx_.lock();
  return alive.size();
}

void CommandHandlers::gate_on_recovery(pid_t pid, uint32_t command)
{
  if (!recovering_.load(std::memory_order_acquire)) return;
  switch (command) {
    case AGNOCAST_CMD_GET_VERSION:
    case AGNOCAST_CMD_GET_RECOVERY_STATUS:
    case AGNOCAST_CMD_GET_INSTANCE:
    case AGNOCAST_CMD_BIND_THREAD:
    case AGNOCAST_CMD_RESTORE_PROCESS:
    case AGNOCAST_CMD_RESTORE_MAPPINGS:
    case AGNOCAST_CMD_RESTORE_PUBLISHER:
    case AGNOCAST_CMD_RESTORE_SUBSCRIBER:
    case AGNOCAST_CMD_RESTORE_ENTRIES:
    case AGNOCAST_CMD_RESTORE_DONE:
      return;
    default:
      break;
  }
  std::unique_lock<std::mutex> lock(recovery_mtx_);
  // A client in the middle of restoring may replay what has no RESTORE_*
  // counterpart. None of these hands memory back to a publisher.
  if (
    recovery_.restoring.count(pid) != 0 &&
    (command == AGNOCAST_CMD_ADD_BRIDGE || command == AGNOCAST_CMD_SET_ROS2_SUBSCRIBER_NUM ||
     command == AGNOCAST_CMD_SET_ROS2_PUBLISHER_NUM ||
     command == AGNOCAST_CMD_ATTACH_SUBSCRIBER_CHANNEL)) {
    return;
  }
  recovery_cv_.wait(lock, [this] { return !recovering_.load(std::memory_order_acquire); });
}

void CommandHandlers::handle_restore_process(int fd, pid_t pid, const void * payload)
{
  if (!payload) {
    send_response(fd, EINVAL);
    return;
  }
  const auto * req = static_cast<const RestoreProcessRequest *>(payload);

  std::unique_lock glock(store_.global_mutex_);
  {
    std::lock_guard<std::mutex> lock(recovery_mtx_);
    if (!recovering_.load(std::memory_order_acquire)) {
      send_response(fd, EBUSY);
      return;
    }
  }
  if (ProcessInfo * known = store_.find_process(pid)) {
    // Loaded from the persisted state: the client only reattaches.
    if (
      persisted_ && !known->exited && known->mempool_entry != nullptr &&
      known->mempool_entry->addr == req->shm_addr) {
      std::lock_guard<std::mutex> lock(recovery_mtx_);
      recovery_.restoring.insert(pid);
      send_response(fd, 0);
      return;
    }
    send_response(fd, EEXIST);
    return;
  }
  MemoryAllocator::MempoolEntry * entry = allocator_.restore_assignment(pid, req->shm_addr);
  if (entry == nullptr) {
    send_response(fd, EINVAL);
    return;
  }

  ProcessInfo proc;
  proc.pid = pid;
  proc.starttime = proc_starttime(pid);
  proc.domain_id = req->domain_id;
  proc.is_performance_bridge_manager = req->is_performance_bridge_manager;
  proc.mempool_entry = entry;
  ProcessInfo & added = store_.proc_info_map_.emplace(pid, std::move(proc)).first->second;
  PERSIST(proc_put(added));
  {
    std::lock_guard<std::mutex> lock(recovery_mtx_);
    recovery_.restoring.insert(pid);
  }
  send_response(fd, 0);
}

void CommandHandlers::handle_restore_mappings(int fd, pid_t pid, const void * payload)
{
  if (!payload) {
    send_response(fd, EINVAL);
    return;
  }
  const auto * req = static_cast<const RestoreMappingsRequest *>(payload);
  if (req->mapping_num > AGNOCAST_PROTO_RESTORE_BATCH) {
    send_response(fd, EINVAL);
    return;
  }

  std::unique_lock glock(store_.global_mutex_);
  std::lock_guard<std::mutex> lock(recovery_mtx_);
  if (recovery_.restoring.count(pid) == 0) {
    send_response(fd, EPERM);
    return;
  }
  for (uint32_t i = 0; i < req->mapping_num; i++) {
    const AgnocastRestoreMapping & m = req->mappings[i];
    MemoryAllocator::MempoolEntry * entry = allocator_.find_entry(m.shm_addr);
    if (entry == nullptr) continue;
    if (allocator_.reference_memory(entry, pid) == 0) PERSIST(map_put(pid, m.shm_addr));
    recovery_.pool_owner[m.shm_addr] = m.pid;
  }
  send_response(fd, 0);
}

void CommandHandlers::handle_restore_publisher(int fd, pid_t pid, const void * payload)
{
  if (!payload) {
    send_response(fd, EINVAL);
    return;
  }
  const auto * req = static_cast<const RestorePublisherRequest *>(payload);
  if (
    req->publisher_id < 0 ||
    req->publisher_id >= static_cast<int32_t>(AGNOCAST_PROTO_MAX_TOPIC_LOCAL_ID)) {
    send_response(fd, EINVAL);
    return;
  }

  std::unique_lock glock(store_.global_mutex_);
  {
    std::lock_guard<std::mutex> lock(recovery_mtx_);
    if (recovery_.restoring.count(pid) == 0) {
      send_response(fd, EPERM);
      return;
    }
  }
  TopicWrapper * wrapper = store_.find_or_create_topic_for_process(pid, req->topic_name);
  TopicStruct & topic = wrapper->topic;
  if (const auto known = topic.pub_info_map.find(req->publisher_id);
      persisted_ && known != topic.pub_info_map.end() && known->second.pid == pid) {
    known->second.restored_last_entry_id = req->last_entry_id;
    send_response(fd, 0);
    return;
  }
  if (
    topic.pub_info_map.count(req->publisher_id) != 0 ||
    topic.sub_info_map.count(req->publisher_id) != 0) {
    send_response(fd, EEXIST);
    return;
  }

  PublisherInfo info;
  info.id = req->publisher_id;
  info.domain_id = wrapper->domain_id;
  info.pid = pid;
  info.node_name = req->node_name;
  info.qos_depth = req->qos_depth;
  info.qos_is_transient_local = req->qos_is_transient_local;
  info.is_bridge = req->is_bridge;
  info.restored_last_entry_id = req->last_entry_id;
  PublisherInfo & added = topic.pub_info_map.emplace(info.id, std::move(info)).first->second;
  topic.current_pubsub_id = std::max(topic.current_pubsub_id, req->publisher_id + 1);
  topic.current_entry_id = std::max(topic.current_entry_id, req->last_entry_id + 1);
  PERSIST(counters(*wrapper));
  PERSIST(pub_put(*wrapper, added));
  for (auto & [id, sub] : topic.sub_info_map) {
    (void)id;
    sub.need_mmap_update = true;
  }
  send_response(fd, 0);
}

void CommandHandlers::handle_restore_subscriber(
  int fd, pid_t pid, const void * payload, int notify_eventfd)
{
  if (!payload) {
    if (notify_eventfd >= 0) close(notify_eventfd);
    send_response(fd, EINVAL);
    return;
  }
  const auto * req = static_cast<const RestoreSubscriberRequest *>(payload);
  if (
    req->subscriber_id < 0 ||
    req->subscriber_id >= static_cast<int32_t>(AGNOCAST_PROTO_MAX_TOPIC_LOCAL_ID)) {
    if (notify_eventfd >= 0) close(notify_eventfd);
    send_response(fd, EINVAL);
    return;
  }

  std::unique_lock glock(store_.global_mutex_);
  {
    std::lock_guard<std::mutex> lock(recovery_mtx_);
    if (recovery_.restoring.count(pid) == 0) {
      if (notify_eventfd >= 0) close(notify_eventfd);
      send_response(fd, EPERM);
      return;
    }
  }
  TopicWrapper * wrapper = store_.find_or_create_topic_for_process(pid, req->topic_name);
  TopicStruct & topic = wrapper->topic;
  if (const auto known = topic.sub_info_map.find(req->subscriber_id);
      persisted_ && known != topic.sub_info_map.end() && known->second.pid == pid) {
    // The persisted receive position counts pushes the client never took; its
    // own position and held entries win (see finish_recovery_locked).
    SubscriberInfo & sub = known->second;
    if (sub.notify_eventfd >= 0) close(sub.notify_eventfd);
    sub.notify_eventfd = notify_eventfd;
    sub.latest_received_entry_id = req->latest_received_entry_id;
    sub.need_mmap_update = true;
    PERSIST(sub_cursor(*wrapper, sub));
    {
      std::lock_guard<std::mutex> lock(recovery_mtx_);
      recovery_.reconcile.push_back(
        Claim{TopicKey{req->topic_name, wrapper->domain_id}, req->subscriber_id, -1, 0});
    }
    send_response(fd, 0);
    return;
  }
  if (
    topic.pub_info_map.count(req->subscriber_id) != 0 ||
    topic.sub_info_map.count(req->subscriber_id) != 0) {
    if (notify_eventfd >= 0) close(notify_eventfd);
    send_response(fd, EEXIST);
    return;
  }

  SubscriberInfo info;
  info.id = req->subscriber_id;
  info.domain_id = wrapper->domain_id;
  info.pid = pid;
  info.qos_depth = req->qos_depth;
  info.qos_is_transient_local = req->qos_is_transient_local;
  info.qos_is_reliable = req->qos_is_reliable;
  info.latest_received_entry_id = req->latest_received_entry_id;
  info.node_name = req->node_name;
  info.is_take_sub = req->is_take_sub;
  info.ignore_local_publications = req->ignore_local_publications;
  info.is_bridge = req->is_bridge;
  // The pools it mapped were restored; set_publisher_shm_info() skips those.
  info.need_mmap_update = true;
  info.notify_eventfd = notify_eventfd;
  SubscriberInfo & added = topic.sub_info_map.emplace(info.id, std::move(info)).first->second;
  topic.current_pubsub_id = std::max(topic.current_pubsub_id, req->subscriber_id + 1);
  topic.current_entry_id = std::max(topic.current_entry_id, req->latest_received_entry_id + 1);
  PERSIST(counters(*wrapper));
  PERSIST(sub_put(*wrapper, added));
  send_response(fd, 0);
}

void CommandHandlers::handle_restore_entries(int fd, pid_t pid, const void * payload)
{
  if (!payload) {
    send_response(fd, EINVAL);
    return;
  }
  const auto * req = static_cast<const RestoreEntriesRequest *>(payload);
  if (req->entry_num > AGNOCAST_PROTO_RESTORE_BATCH) {
    send_response(fd, EINVAL);
    return;
  }

  std::unique_lock glock(store_.global_mutex_);
  std::lock_guard<std::mutex> lock(recovery_mtx_);
  if (recovery_.restoring.count(pid) == 0) {
    send_response(fd, EPERM);
    return;
  }
  TopicWrapper * wrapper = store_.find_topic_for_process(pid, req->topic_name);
  if (!wrapper) {
    send_response(fd, EINVAL);
    return;
  }
  TopicStruct & topic = wrapper->topic;

  if (req->kind == AGNOCAST_RESTORE_ENTRY_HELD || req->kind == AGNOCAST_RESTORE_ENTRY_DELIVERED) {
    SubscriberInfo * sub = find_subscriber_info(wrapper, req->pubsub_id);
    if (!sub || sub->pid != pid) {
      send_response(fd, EPERM);
      return;
    }
    for (uint32_t i = 0; i < req->entry_num; i++) {
      const AgnocastRestoreEntry & e = req->entries[i];
      if (e.entry_id < 0) continue;
      topic.current_entry_id = std::max(topic.current_entry_id, e.entry_id + 1);
      if (req->kind == AGNOCAST_RESTORE_ENTRY_DELIVERED) {
        recovery_.delivered[TopicKey{req->topic_name, wrapper->domain_id}][e.entry_id] = e.addr;
        continue;
      }
      recovery_.claims.push_back(
        Claim{TopicKey{req->topic_name, wrapper->domain_id}, req->pubsub_id, e.entry_id, e.addr});
      recovery_.status.claim_num++;
      topic.current_entry_id = std::max(topic.current_entry_id, e.entry_id + 1);
    }
    send_response(fd, 0);
    return;
  }

  PublisherInfo * pub = find_publisher_info(wrapper, req->pubsub_id);
  ProcessInfo * proc = store_.find_process(pid);
  if (!pub || pub->pid != pid || !proc) {
    send_response(fd, EPERM);
    return;
  }
  const uint64_t pool_start = proc->mempool_entry->addr;
  const uint64_t pool_end = pool_start + allocator_.mempool_size_bytes();
  for (uint32_t i = 0; i < req->entry_num; i++) {
    const AgnocastRestoreEntry & e = req->entries[i];
    if (e.addr < pool_start || e.addr >= pool_end) continue;  // not its memory
    if (req->kind == AGNOCAST_RESTORE_ENTRY_PENDING) {
      pub->pending_addrs.insert(e.addr);
      continue;
    }
    if (req->kind != AGNOCAST_RESTORE_ENTRY_PUBLISHED || e.entry_id < 0) continue;
    auto [it, inserted] = topic.entries.try_emplace(e.entry_id);
    if (!inserted) continue;  // persisted already, or two publishers sharing an id
    it->second.entry_id = e.entry_id;
    it->second.publisher_id = pub->id;
    it->second.msg_virtual_address = e.addr;
    pub->entries_num++;
    topic.current_entry_id = std::max(topic.current_entry_id, e.entry_id + 1);
    PERSIST(counters(*wrapper));
    PERSIST(entry_put(*wrapper, it->second));
  }
  send_response(fd, 0);
}

void CommandHandlers::handle_restore_done(int fd, pid_t pid)
{
  {
    std::lock_guard<std::mutex> lock(recovery_mtx_);
    if (!recovering_.load(std::memory_order_acquire)) {
      send_response(fd, EBUSY);
      return;
    }
    recovery_.restoring.erase(pid);
    recovery_.restored.insert(pid);
    recovery_.expected.erase(pid);
    recovery_.status.restored_num++;
  }
  try_finish_recovery();
  send_response(fd, 0);
}

void CommandHandlers::forget_restoring_client(pid_t pid)
{
  {
    std::lock_guard<std::mutex> lock(recovery_mtx_);
    if (!recovering_.load(std::memory_order_acquire)) return;
    const bool was_restoring = recovery_.restoring.erase(pid) != 0;
    const bool was_expected = recovery_.expected.erase(pid) != 0;
    if (!was_restoring && !was_expected) return;
    recovery_.dead.insert(pid);
    recovery_.status.dead_num++;
  }
  try_finish_recovery();
}

void CommandHandlers::try_finish_recovery()
{
  std::unique_lock glock(store_.global_mutex_);
  std::lock_guard<std::mutex> lock(recovery_mtx_);
  if (!recovering_.load(std::memory_order_acquire)) return;
  if (!recovery_.expected.empty() || !recovery_.restoring.empty()) return;
  finish_recovery_locked();
}

void CommandHandlers::finish_recovery_locked()
{
  const uint64_t pool_size = allocator_.mempool_size_bytes();
  auto owner_of = [&](uint64_t addr) -> pid_t {
    for (const auto & [pool, owner] : recovery_.pool_owner) {
      if (addr >= pool && addr < pool + pool_size) return owner;
    }
    return 0;
  };
  auto alive_client = [&](pid_t p) {
    const ProcessInfo * proc = store_.find_process(p);
    return proc != nullptr && !proc->exited;
  };

  // A persisted subscriber's references include pushes it never took and
  // releases it queued in a ring the daemon never drained: drop them, and take
  // what it reports below.
  for (const Claim & r : recovery_.reconcile) {
    TopicWrapper * wrapper = store_.find_topic(r.key);
    if (!wrapper) continue;
    for (auto & [eid, en] : wrapper->topic.entries) {
      (void)eid;
      if (en.referencing_subscribers.test_and_clear(static_cast<size_t>(r.subscriber_id))) {
        PERSIST(ref(*wrapper, en, r.subscriber_id, false));
      }
    }
  }
  recovery_.reconcile.clear();

  // Every subscriber has reported: give each reference back to its entry.
  for (const Claim & c : recovery_.claims) {
    TopicWrapper * wrapper = store_.find_topic(c.key);
    if (!wrapper) continue;
    TopicStruct & topic = wrapper->topic;
    if (find_subscriber_info(wrapper, c.subscriber_id) == nullptr) continue;  // gone since
    EntryNode * en = find_message_entry(topic, c.entry_id);
    if (en == nullptr) {
      // No publisher reported it as an entry. A live one reports every entry
      // it was not told to free, so either its publish reply was lost (the
      // address is pending: the entry is its own, and the repeated publish
      // will be answered from it), or the publisher died: then the entry is
      // kept for the subscriber holding it under a record of the dead
      // process, as exit cleanup would have left it.
      const pid_t owner = owner_of(c.addr);
      // A process may have several publishers on the topic: the one whose
      // publish is pending, else any of them.
      PublisherInfo * holder = nullptr;
      for (auto & [id, pub] : topic.pub_info_map) {
        (void)id;
        if (pub.pid != owner) continue;
        if (pub.pending_addrs.count(c.addr) != 0) {
          holder = &pub;
          break;
        }
        if (holder == nullptr) holder = &pub;
      }
      const bool pending = holder != nullptr && holder->pending_addrs.count(c.addr) != 0;
      if (owner == 0 || (alive_client(owner) && !pending)) {
        recovery_.status.rejected_claim_num++;
        continue;
      }
      if (holder == nullptr) {
        if (topic.current_pubsub_id >= static_cast<int32_t>(AGNOCAST_PROTO_MAX_TOPIC_LOCAL_ID)) {
          recovery_.status.rejected_claim_num++;
          continue;
        }
        PublisherInfo info;
        info.id = topic.current_pubsub_id++;
        info.domain_id = wrapper->domain_id;
        info.pid = owner;
        info.node_name = "(exited during a daemon restart)";
        holder = &topic.pub_info_map.emplace(info.id, std::move(info)).first->second;
        PERSIST(counters(*wrapper));
        PERSIST(pub_put(*wrapper, *holder));
      }
      auto [it, inserted] = topic.entries.try_emplace(c.entry_id);
      (void)inserted;
      it->second.entry_id = c.entry_id;
      it->second.publisher_id = holder->id;
      it->second.msg_virtual_address = c.addr;
      holder->entries_num++;
      en = &it->second;
      PERSIST(entry_put(*wrapper, *en));
      if (!pending) recovery_.status.orphan_claim_num++;
    } else if (en->msg_virtual_address != c.addr) {
      recovery_.status.rejected_claim_num++;
      continue;
    }
    if (!en->referencing_subscribers.test_and_set(static_cast<size_t>(c.subscriber_id))) {
      PERSIST(ref(*wrapper, *en, c.subscriber_id, true));
    }
  }
  recovery_.claims.clear();

  // A pending publish no subscriber holds may still have been committed and
  // delivered (and released since). A publisher has at most one publish
  // without a reply, so if it was committed it is that publisher's newest
  // entry, and a subscriber that got it reports it as the newest it got from
  // that publisher. Put the entry back under its id, so the repeated publish
  // is answered from it and the subscribers that already got it do not get
  // it again.
  for (auto & [key, delivered] : recovery_.delivered) {
    TopicWrapper * wrapper = store_.find_topic(key);
    if (!wrapper) continue;
    TopicStruct & topic = wrapper->topic;
    for (auto & [pub_id, pub] : topic.pub_info_map) {
      (void)pub_id;
      for (const uint64_t addr : pub.pending_addrs) {
        bool present = false;
        for (const auto & [eid, en] : topic.entries) {
          (void)eid;
          if (en.publisher_id == pub.id && en.msg_virtual_address == addr) present = true;
        }
        if (present) continue;
        // The publisher reuses an address once told to free it, so an older
        // message may have had the same one: only an id newer than the last
        // one the publisher was answered with can be the pending publish.
        int64_t found = -1;
        for (const auto & [eid, daddr] : delivered) {
          if (daddr != addr || eid <= pub.restored_last_entry_id) continue;
          if (topic.entries.count(eid) == 0) found = std::max(found, eid);
        }
        if (found < 0) continue;
        auto [it, inserted] = topic.entries.try_emplace(found);
        (void)inserted;
        it->second.entry_id = found;
        it->second.publisher_id = pub.id;
        it->second.msg_virtual_address = addr;
        pub.entries_num++;
        PERSIST(entry_put(*wrapper, it->second));
      }
    }
  }
  recovery_.delivered.clear();

  // The predecessor's clients that died while it was down never got an exit
  // cleanup: their shared memory objects are still linked.
  for (const pid_t p : recovery_.dead) {
    if (!alive_client(p)) unlink_posix_resources_for_exit(p, {});
  }

  PERSIST(commit());
  recovery_.status.recovering = 0;
  recovery_.status.grace_ns = monotonic_ns() - recovery_.begin_ns;
  recovering_.store(false, std::memory_order_release);
  fprintf(
    stderr,
    "agnocast_daemon: recovery done in %.3f ms: %u restored, %u dead, %u fenced, %u references "
    "(%u of exited publishers, %u rejected)\n",
    static_cast<double>(recovery_.status.grace_ns) / 1e6, recovery_.status.restored_num,
    recovery_.status.dead_num, recovery_.status.fenced_num, recovery_.status.claim_num,
    recovery_.status.orphan_claim_num, recovery_.status.rejected_claim_num);
  recovery_cv_.notify_all();

  recovery_mtx_.unlock();
  persist_state_locked();
  recovery_mtx_.lock();
}

// Watches the expected clients that have not restored: one known to be dead
// is settled, and one still not restored after AGNOCAST_DAEMON_RECOVERY_FENCE_MS
// (0: never) is killed, which settles it too. The daemon learned of these
// pids from its own clients' sockets, so they name processes it may act on.
void CommandHandlers::recovery_watchdog_main()
{
  const int64_t fence_ms = env_ms("AGNOCAST_DAEMON_RECOVERY_FENCE_MS", 3000);
  std::unordered_set<pid_t> fenced;
  std::unique_lock<std::mutex> lock(recovery_mtx_);
  while (!stop_watchdog_ && recovering_.load(std::memory_order_acquire)) {
    recovery_cv_.wait_for(lock, std::chrono::milliseconds(20));
    if (stop_watchdog_ || !recovering_.load(std::memory_order_acquire)) break;

    std::vector<pid_t> gone;
    for (const auto & [p, starttime] : recovery_.expected) {
      if (!proc_alive(p, starttime)) gone.push_back(p);
    }
    const bool overdue = fence_ms > 0 && monotonic_ns() - recovery_.begin_ns > fence_ms * 1000000LL;
    if (overdue) {
      for (const auto & [p, starttime] : recovery_.expected) {
        if (fenced.count(p) != 0 || !proc_alive(p, starttime)) continue;
        fprintf(
          stderr, "agnocast_daemon: pid %d did not restore within %lld ms; killing it\n", p,
          static_cast<long long>(fence_ms));
        if (kill(p, SIGKILL) == 0) {
          fenced.insert(p);
          recovery_.status.fenced_num++;
        }
      }
    }
    if (gone.empty()) continue;
    for (const pid_t p : gone) {
      recovery_.expected.erase(p);
      recovery_.dead.insert(p);
      recovery_.status.dead_num++;
    }
    lock.unlock();
    try_finish_recovery();
    lock.lock();
  }
}

void CommandHandlers::handle_get_recovery_status(int fd)
{
  GetRecoveryStatusResponse resp{};
  {
    std::lock_guard<std::mutex> lock(recovery_mtx_);
    resp = recovery_.status;
    if (recovering_.load(std::memory_order_acquire)) {
      resp.grace_ns = monotonic_ns() - recovery_.begin_ns;
    }
  }
  send_response(fd, 0, &resp, sizeof(resp));
}
