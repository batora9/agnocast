// SPDX-License-Identifier: Apache-2.0
#include "metadata_dump.hpp"
#include "metadata_store.hpp"

#include <gtest/gtest.h>

#include <mutex>
#include <shared_mutex>
#include <sstream>
#include <string>

namespace
{

std::string dump(const MetadataStore & store)
{
  std::ostringstream out;
  dump_metadata_json(store, out);
  return out.str();
}

TopicWrapper * add_topic(MetadataStore & store, const std::string & name)
{
  std::unique_lock<CeilingSharedMutex> lock(store.global_mutex_);
  return store.find_or_create_topic(TopicKey{name, 0});
}

void add_entry(TopicWrapper * w, int64_t id, int32_t publisher_id, std::initializer_list<int> refs)
{
  auto [it, inserted] = w->topic.entries.try_emplace(id);
  ASSERT_TRUE(inserted);
  it->second.entry_id = id;
  it->second.publisher_id = publisher_id;
  for (const int bit : refs) it->second.referencing_subscribers.test_and_set(bit);
}

}  // namespace

TEST(MetadataDump, ListsEntriesWithTheirReferences)
{
  MetadataStore store;
  TopicWrapper * w = add_topic(store, "/t");
  w->topic.pub_info_map[0].id = 0;
  w->topic.pub_info_map[0].node_name = "/pub";
  w->topic.sub_info_map[1].id = 1;
  w->topic.sub_info_map[1].node_name = "/sub";
  add_entry(w, 7, 0, {1});
  add_entry(w, 8, 0, {});

  const std::string json = dump(store);
  EXPECT_NE(json.find("\"name\":\"/t\""), std::string::npos) << json;
  EXPECT_NE(json.find("{\"id\":7,\"publisher_id\":0,\"refs\":[1]}"), std::string::npos) << json;
  EXPECT_NE(json.find("{\"id\":8,\"publisher_id\":0,\"refs\":[]}"), std::string::npos) << json;
  EXPECT_NE(json.find("\"orphan_refs\":[]"), std::string::npos) << json;
}

// A reference whose subscriber is no longer registered is what a missed
// exit cleanup would leave behind; the dump must single it out.
TEST(MetadataDump, ReportsReferencesOfUnregisteredSubscribersAsOrphans)
{
  MetadataStore store;
  TopicWrapper * w = add_topic(store, "/t");
  w->topic.sub_info_map[1].id = 1;
  add_entry(w, 7, 0, {1, 3});
  add_entry(w, 9, 0, {3});

  const std::string json = dump(store);
  EXPECT_NE(
    json.find("\"orphan_refs\":[{\"entry_id\":7,\"subscriber_id\":3},"
              "{\"entry_id\":9,\"subscriber_id\":3}]"),
    std::string::npos)
    << json;
}

TEST(MetadataDump, EscapesNodeNames)
{
  MetadataStore store;
  TopicWrapper * w = add_topic(store, "/t");
  w->topic.sub_info_map[1].id = 1;
  w->topic.sub_info_map[1].node_name = "a\"b\\c";

  const std::string json = dump(store);
  EXPECT_NE(json.find("\"node_name\":\"a\\\"b\\\\c\""), std::string::npos) << json;
}
