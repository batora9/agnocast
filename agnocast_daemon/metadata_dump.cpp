// SPDX-License-Identifier: Apache-2.0
#include "metadata_dump.hpp"

#include <unistd.h>

#include <algorithm>
#include <cstdio>
#include <fstream>
#include <mutex>
#include <shared_mutex>
#include <vector>

namespace
{

std::string json_string(const std::string & s)
{
  std::string out = "\"";
  for (const char c : s) {
    switch (c) {
      case '"':
        out += "\\\"";
        break;
      case '\\':
        out += "\\\\";
        break;
      case '\n':
        out += "\\n";
        break;
      default:
        if (static_cast<unsigned char>(c) < 0x20) {
          char buf[8];
          std::snprintf(buf, sizeof(buf), "\\u%04x", static_cast<unsigned>(c));
          out += buf;
        } else {
          out += c;
        }
    }
  }
  out += "\"";
  return out;
}

template <typename T>
void json_array(std::ostream & out, const std::vector<T> & values)
{
  out << "[";
  for (size_t i = 0; i < values.size(); i++) {
    out << (i == 0 ? "" : ",") << values[i];
  }
  out << "]";
}

void dump_topic(const TopicWrapper & wrapper, std::ostream & out)
{
  std::shared_lock<CeilingSharedMutex> topic_lock(wrapper.topic_rwsem);
  const TopicStruct & topic = wrapper.topic;

  out << "{\"name\":" << json_string(wrapper.key) << ",\"domain_id\":" << wrapper.domain_id
      << ",\"current_entry_id\":" << topic.current_entry_id;

  // Sorted by id so that two dumps diff cleanly.
  std::vector<int32_t> pub_ids;
  for (const auto & [id, pub] : topic.pub_info_map) pub_ids.push_back(id);
  std::sort(pub_ids.begin(), pub_ids.end());
  out << ",\"publishers\":[";
  for (size_t i = 0; i < pub_ids.size(); i++) {
    const PublisherInfo & pub = topic.pub_info_map.at(pub_ids[i]);
    out << (i == 0 ? "" : ",") << "{\"id\":" << pub.id << ",\"pid\":" << pub.pid
        << ",\"node_name\":" << json_string(pub.node_name) << ",\"qos_depth\":" << pub.qos_depth
        << ",\"entries_num\":" << pub.entries_num << "}";
  }
  out << "]";

  std::vector<int32_t> sub_ids;
  for (const auto & [id, sub] : topic.sub_info_map) sub_ids.push_back(id);
  std::sort(sub_ids.begin(), sub_ids.end());
  out << ",\"subscribers\":[";
  for (size_t i = 0; i < sub_ids.size(); i++) {
    const SubscriberInfo & sub = topic.sub_info_map.at(sub_ids[i]);
    out << (i == 0 ? "" : ",") << "{\"id\":" << sub.id << ",\"pid\":" << sub.pid
        << ",\"node_name\":" << json_string(sub.node_name) << ",\"qos_depth\":" << sub.qos_depth
        << ",\"latest_received_entry_id\":" << sub.latest_received_entry_id;
    if (sub.channel) {
      SubscriberChannel & channel = *sub.channel;
      std::lock_guard<CeilingMutex> channel_lock(channel.mtx);
      const uint64_t tail = __atomic_load_n(&channel.shm->push.tail, __ATOMIC_ACQUIRE);
      // The ids the daemon pushed and the subscriber has not consumed yet; each
      // holds this subscriber's reference until it is taken or dropped.
      std::vector<int64_t> unread;
      if (channel.push_head - tail <= AGNOCAST_PUSH_RING_SLOTS) {
        for (uint64_t pos = tail; pos != channel.push_head; pos++) {
          unread.push_back(channel.pushed_ids[pos % AGNOCAST_PUSH_RING_SLOTS]);
        }
      }
      out << ",\"channel\":{\"push_head\":" << channel.push_head << ",\"push_tail\":" << tail
          << ",\"ipc_pending\":" << (channel.ipc_pending ? "true" : "false") << ",\"unread_ids\":";
      json_array(out, unread);
      out << "}";
    }
    out << "}";
  }
  out << "]";

  out << ",\"entries\":[";
  std::vector<std::string> orphans;
  bool first = true;
  for (const auto & [entry_id, entry] : topic.entries) {
    std::vector<size_t> refs;
    for (size_t bit = 0; bit < AtomicSubscriberBitmap::kBits; bit++) {
      if (!entry.referencing_subscribers.test(bit)) continue;
      refs.push_back(bit);
      if (topic.sub_info_map.count(static_cast<int32_t>(bit)) == 0) {
        orphans.push_back(
          "{\"entry_id\":" + std::to_string(entry_id) +
          ",\"subscriber_id\":" + std::to_string(bit) + "}");
      }
    }
    out << (first ? "" : ",") << "{\"id\":" << entry_id
        << ",\"publisher_id\":" << entry.publisher_id << ",\"refs\":";
    json_array(out, refs);
    out << "}";
    first = false;
  }
  out << "],\"orphan_refs\":";
  json_array(out, orphans);
  out << "}";
}

}  // namespace

void dump_metadata_json(const MetadataStore & store, std::ostream & out)
{
  std::shared_lock<CeilingSharedMutex> global_lock(store.global_mutex_);

  std::vector<const TopicWrapper *> topics;
  for (const auto & [key, wrapper] : store.topic_map_) topics.push_back(wrapper.get());
  std::sort(topics.begin(), topics.end(), [](const TopicWrapper * a, const TopicWrapper * b) {
    return a->domain_id != b->domain_id ? a->domain_id < b->domain_id : a->key < b->key;
  });

  std::vector<pid_t> pids;
  for (const auto & [pid, info] : store.proc_info_map_) pids.push_back(pid);
  std::sort(pids.begin(), pids.end());

  out << "{\"daemon_pid\":" << getpid() << ",\"processes\":[";
  for (size_t i = 0; i < pids.size(); i++) {
    const ProcessInfo & info = store.proc_info_map_.at(pids[i]);
    out << (i == 0 ? "" : ",") << "{\"pid\":" << info.pid
        << ",\"exited\":" << (info.exited ? "true" : "false") << "}";
  }
  out << "],\"topics\":[";
  for (size_t i = 0; i < topics.size(); i++) {
    out << (i == 0 ? "" : ",");
    dump_topic(*topics[i], out);
  }
  out << "]}\n";
}

bool dump_metadata_to_file(const MetadataStore & store, const std::string & path)
{
  const std::string tmp = path + ".tmp";
  {
    std::ofstream out(tmp, std::ios::trunc);
    if (!out) return false;
    dump_metadata_json(store, out);
    out.flush();
    if (!out) {
      std::remove(tmp.c_str());
      return false;
    }
  }
  if (std::rename(tmp.c_str(), path.c_str()) != 0) {
    std::remove(tmp.c_str());
    return false;
  }
  return true;
}
