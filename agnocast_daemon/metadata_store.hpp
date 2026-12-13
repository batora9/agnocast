// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "ceiling_mutex.hpp"
#include "memory_allocator.hpp"
#include "message_entry.hpp"

#include <sys/types.h>

#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

// ============================================================
// Data structures — userspace equivalents of agnocast_internal.h
// ============================================================

struct TopicKey
{
  std::string name;
  uint32_t domain_id = 0;

  bool operator==(const TopicKey & other) const
  {
    return domain_id == other.domain_id && name == other.name;
  }
};

struct TopicKeyHash
{
  std::size_t operator()(const TopicKey & key) const
  {
    return std::hash<std::string>{}(key.name) ^ (static_cast<std::size_t>(key.domain_id) << 1);
  }
};

struct ExitSubscriptionEntry
{
  std::string topic_name;
  int32_t subscriber_id = 0;  // topic_local_id_t
};

// Equivalent of agnocast_kmod::process_info.
// ipc_namespace is omitted: container isolation is a future concern.
struct ProcessInfo
{
  bool exited = false;
  // Between the first and the last step of its exit cleanup
  // (CommandHandlers::process_exit_cleanup).
  bool cleaning = false;
  bool is_performance_bridge_manager = false;
  pid_t pid = 0;
  // From /proc/<pid>/stat (0 when unknown); with pid, names the process in
  // the state file across pid reuse.
  uint64_t starttime = 0;
  // The process's ROS_DOMAIN_ID (0 if unset), fixed for the process's lifetime.
  uint32_t domain_id = 0;
  MemoryAllocator::MempoolEntry * mempool_entry = nullptr;  // owned by MemoryAllocator
  int32_t persist_slot = -1;                                // see persist.hpp
  std::vector<ExitSubscriptionEntry> exit_subscriptions;
};

// Equivalent of agnocast_kmod::publisher_info.
struct PublisherInfo
{
  int32_t id = 0;  // topic_local_id_t
  uint32_t domain_id = 0;
  pid_t pid = 0;
  std::string node_name;
  uint32_t qos_depth = 0;
  bool qos_is_transient_local = false;
  uint32_t entries_num = 0;
  bool is_bridge = false;
  // After a daemon restart: addresses of messages this publisher asked to
  // publish without getting the reply. A repeated publish of one of them is
  // answered from the entry already there, if any (see protocol.h).
  std::unordered_set<uint64_t> pending_addrs;
  // After a daemon restart: the newest id this publisher had been answered
  // with. A pending publish was committed, if at all, under a newer one.
  int64_t restored_last_entry_id = -1;
  int32_t persist_slot = -1;  // see persist.hpp
};

// The daemon's side of a subscriber's AgnocastSubscriberChannel. Owns the
// mapping; it is unmapped when the SubscriberInfo holding it is erased, which
// happens only under global_mutex_ held exclusively, so no handler can still be
// reading through it.
struct SubscriberChannel
{
  AgnocastSubscriberChannel * shm = nullptr;

  // Serializes the daemon-side accessors of this channel that may run under a
  // shared topic lock.
  CeilingMutex mtx;

  // The daemon's own copies of push.head and push.ipc_pending. The shared ones
  // are only published for the subscriber, which could overwrite them.
  uint64_t push_head = 0;
  bool ipc_pending = true;

  // The entry id the daemon put in each push slot. Dropping a slot clears the
  // reference of the id recorded here, not of whatever the slot now holds,
  // which the subscriber could have overwritten.
  int64_t pushed_ids[AGNOCAST_PUSH_RING_SLOTS] = {};

  // The daemon's own copy of release.tail, for the same reason.
  uint64_t release_tail = 0;

  explicit SubscriberChannel(AgnocastSubscriberChannel * mapped) : shm(mapped) {}
  ~SubscriberChannel();
  SubscriberChannel(const SubscriberChannel &) = delete;
  SubscriberChannel & operator=(const SubscriberChannel &) = delete;
  SubscriberChannel(SubscriberChannel &&) = delete;
  SubscriberChannel & operator=(SubscriberChannel &&) = delete;
};

// Equivalent of agnocast_kmod::subscriber_info.
struct SubscriberInfo
{
  int32_t id = 0;  // topic_local_id_t
  uint32_t domain_id = 0;
  pid_t pid = 0;
  uint32_t qos_depth = 0;
  bool qos_is_transient_local = false;
  bool qos_is_reliable = false;
  int64_t latest_received_entry_id = -1;
  std::string node_name;
  bool is_take_sub = false;
  bool ignore_local_publications = false;
  bool need_mmap_update = false;
  bool is_bridge = false;
  // The subscriber's notification eventfd, received over SCM_RIGHTS at
  // registration and owned by the daemon from then on (-1 when none was sent).
  // The kernel module resolves the caller's fd to an eventfd_ctx instead; a
  // userspace daemon cannot, so the descriptor itself has to be passed.
  int notify_eventfd = -1;
  // Set by AGNOCAST_CMD_ATTACH_SUBSCRIBER_CHANNEL; null for a subscriber that
  // never attached one, which then uses the plain request path throughout.
  std::unique_ptr<SubscriberChannel> channel;
  int32_t persist_slot = -1;  // see persist.hpp
};

// Equivalent of agnocast_kmod::topic_struct.
// The red-black tree (struct rb_root) is replaced by std::map<int64_t, EntryNode>.
struct TopicStruct
{
  std::map<int64_t, EntryNode> entries;  // keyed by entry_id
  std::unordered_map<int32_t, PublisherInfo> pub_info_map;
  std::unordered_map<int32_t, SubscriberInfo> sub_info_map;
  int32_t current_pubsub_id = 0;
  int64_t current_entry_id = 0;
  uint32_t ros2_subscriber_num = 0;
  uint32_t ros2_publisher_num = 0;
};

// Equivalent of agnocast_kmod::topic_wrapper.
// Heap-allocated (via unique_ptr in MetadataStore::topic_map_) because
// its lock is neither copyable nor movable.
struct TopicWrapper
{
  std::string key;
  uint32_t domain_id = 0;

  // Lock ordering: global_mutex_ (MetadataStore) → topic_rwsem → mutex_ (MemoryAllocator).
  // shared_lock  for queries, receive/take, and release_ref (entry ref bits are atomic).
  // unique_lock  for publish and other operations that change the entries map.
  mutable CeilingSharedMutex topic_rwsem;

  TopicStruct topic;
  int32_t persist_tid = -1;  // see persist.hpp

  TopicWrapper() = default;
  TopicWrapper(const TopicWrapper &) = delete;
  TopicWrapper & operator=(const TopicWrapper &) = delete;
  TopicWrapper(TopicWrapper &&) = delete;
  TopicWrapper & operator=(TopicWrapper &&) = delete;
};

// Equivalent of agnocast_kmod::bridge_info.
struct BridgeInfo
{
  std::string topic_name;
  pid_t pid = 0;
  bool has_r2a = false;  // ROS2 → Agnocast
  bool has_a2r = false;  // Agnocast → ROS2
};

// ============================================================
// MetadataStore — owns all runtime state
// ============================================================

// Equivalent of the three global hashtables in agnocast_kmod/agnocast_internal.c
// (topic_hashtable, proc_info_htable, bridge_htable) plus global_htables_rwsem.
//
// Lock ordering (to prevent deadlocks, always acquire in this order):
//   1. global_mutex_  (this class)
//   2. topic_rwsem    (per-topic, in TopicWrapper)
//   3. mutex_         (MemoryAllocator)
class MetadataStore
{
public:
  // shared_lock  when searching / reading without modifying the maps.
  // unique_lock  when inserting or erasing entries from the maps.
  mutable CeilingSharedMutex global_mutex_;

  std::unordered_map<TopicKey, std::unique_ptr<TopicWrapper>, TopicKeyHash> topic_map_;
  std::unordered_map<pid_t, ProcessInfo> proc_info_map_;
  std::unordered_map<std::string, BridgeInfo> bridge_map_;

  // Caller must hold global_mutex_ (unique_lock) before calling.
  TopicWrapper * find_or_create_topic(const TopicKey & key);

  // Caller must hold global_mutex_ (at least shared_lock) before calling.
  TopicWrapper * find_topic(const TopicKey & key) const;
  TopicWrapper * find_or_create_topic_for_process(pid_t pid, const std::string & topic_name);
  TopicWrapper * find_topic_for_process(pid_t pid, const std::string & topic_name) const;
  uint32_t get_process_domain_id(pid_t pid) const;
  ProcessInfo * find_process(pid_t pid);
};
