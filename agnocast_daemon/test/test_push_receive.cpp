// SPDX-License-Identifier: Apache-2.0
#include "channel_test_util.hpp"

#include <gtest/gtest.h>

#include <vector>

using agnocast_test::attach_channel;
using agnocast_test::ChannelFixture;
using agnocast_test::kChannelNode;
using agnocast_test::kChannelPubPid;
using agnocast_test::kChannelSubPid;
using agnocast_test::kChannelTopic;
using agnocast_test::TestChannel;

namespace
{

constexpr uint64_t kMsgStride = 64;

uint64_t ring_head(const TestChannel & ch)
{
  return __atomic_load_n(&ch.shm->push.head, __ATOMIC_ACQUIRE);
}

uint64_t ring_tail(const TestChannel & ch)
{
  return __atomic_load_n(&ch.shm->push.tail, __ATOMIC_ACQUIRE);
}

bool ring_ipc_pending(const TestChannel & ch)
{
  return __atomic_load_n(&ch.shm->push.ipc_pending, __ATOMIC_ACQUIRE) != 0;
}

// What agnocastlib's take_pushed does to consume one slot.
AgnocastPushSlot consume(TestChannel & ch)
{
  AgnocastPushRing & ring = ch.shm->push;
  const uint64_t tail = __atomic_load_n(&ring.tail, __ATOMIC_RELAXED);
  const AgnocastPushSlot slot = ring.slots[tail % AGNOCAST_PUSH_RING_SLOTS];
  __atomic_store_n(&ring.tail, tail + 1, __ATOMIC_RELEASE);
  return slot;
}

class PushReceiveTest : public ChannelFixture
{
protected:
  void SetUp() override
  {
    ChannelFixture::SetUp();
    ASSERT_EQ(attach_channel(h, kChannelSubPid, sub_id, ch.dup_fd()), 0);
  }

  // The first request maps the publishers and clears ipc_pending.
  void catch_up()
  {
    ReceiveMsgResponse resp{};
    ASSERT_EQ(h.receive(kChannelTopic, sub_id, &resp, kChannelSubPid), 0);
    ASSERT_FALSE(ring_ipc_pending(ch));
  }

  TestChannel ch;
  uint64_t next_offset = 0;

  int64_t publish_next()
  {
    PublishMsgResponse resp{};
    EXPECT_EQ(publish(next_offset, &resp), 0);
    next_offset += kMsgStride;
    return resp.entry_id;
  }
};

}  // namespace

TEST_F(PushReceiveTest, AttachStartsBehindTheRequest)
{
  EXPECT_TRUE(ring_ipc_pending(ch));
  const int64_t first = publish_next();
  EXPECT_EQ(ring_head(ch), 0U);

  ReceiveMsgResponse resp{};
  ASSERT_EQ(h.receive(kChannelTopic, sub_id, &resp, kChannelSubPid), 0);
  ASSERT_EQ(resp.entry_num, 1U);
  EXPECT_EQ(resp.entry_ids[0], first);
  EXPECT_EQ(resp.pub_shm_num, 1U);
  EXPECT_FALSE(ring_ipc_pending(ch));
}

TEST_F(PushReceiveTest, PublishPushesTheReceiveResult)
{
  catch_up();
  const int64_t first = publish_next();
  ASSERT_EQ(ring_head(ch), 1U);
  const AgnocastPushSlot slot = consume(ch);
  EXPECT_EQ(slot.entry_id, first);
  EXPECT_EQ(slot.entry_addr, pub_addr);
  EXPECT_EQ(h.entry_rc(kChannelTopic, first, sub_id), 1);
  EXPECT_EQ(h.latest_received_entry_id(kChannelTopic, sub_id), first);

  // Already delivered, so the request has nothing more to return.
  ReceiveMsgResponse resp{};
  ASSERT_EQ(h.receive(kChannelTopic, sub_id, &resp, kChannelSubPid), 0);
  EXPECT_EQ(resp.entry_num, 0U);
}

TEST_F(PushReceiveTest, FullDepthDropsTheOldestUnreadSlot)
{
  catch_up();
  std::vector<int64_t> ids;
  for (uint32_t i = 0; i < kSubDepth; i++) ids.push_back(publish_next());
  EXPECT_EQ(ring_head(ch), kSubDepth);
  EXPECT_EQ(ring_tail(ch), 0U);

  // A stalled subscriber keeps the newest depth messages, as a DDS reader
  // history does: the oldest unread slot is dropped and its reference cleared.
  const int64_t newest = publish_next();
  EXPECT_FALSE(ring_ipc_pending(ch));
  EXPECT_EQ(ring_head(ch), kSubDepth + 1);
  EXPECT_EQ(ring_tail(ch), 1U);
  EXPECT_EQ(h.entry_rc(kChannelTopic, ids[0], sub_id), 0);
  EXPECT_EQ(h.entry_rc(kChannelTopic, newest, sub_id), 1);

  // The publisher keeps only its last message, so the dropped one goes back
  // to it on the next publish.
  const int64_t after = publish_next();
  EXPECT_EQ(h.entry_rc(kChannelTopic, ids[0], sub_id), -1);

  // The subscriber now reads the newest depth messages, oldest first.
  for (uint32_t i = 0; i < kSubDepth; i++) {
    const AgnocastPushSlot slot = consume(ch);
    const int64_t want = (i + 2 < kSubDepth) ? ids[i + 2] : (i + 2 == kSubDepth ? newest : after);
    EXPECT_EQ(slot.entry_id, want);
  }
  EXPECT_EQ(ring_tail(ch), ring_head(ch));
}

TEST_F(PushReceiveTest, ADroppedSlotIsNotTakenWithTheTailItWasReadFrom)
{
  catch_up();
  for (uint32_t i = 0; i < kSubDepth; i++) publish_next();

  // The subscriber reads the oldest slot, then the daemon drops it before
  // the subscriber's swap: the swap must fail.
  AgnocastPushRing & ring = ch.shm->push;
  uint64_t seen = __atomic_load_n(&ring.tail, __ATOMIC_ACQUIRE);
  publish_next();
  EXPECT_FALSE(__atomic_compare_exchange_n(
    &ring.tail, &seen, seen + 1, false, __ATOMIC_ACQ_REL, __ATOMIC_ACQUIRE));
  EXPECT_EQ(seen, 1U);
}

TEST_F(PushReceiveTest, DroppingUsesTheDaemonsOwnRecordOfTheSlot)
{
  catch_up();
  std::vector<int64_t> ids;
  for (uint32_t i = 0; i < kSubDepth; i++) ids.push_back(publish_next());

  // A subscriber that overwrites a slot cannot redirect the drop to another
  // entry's reference.
  __atomic_store_n(&ch.shm->push.slots[0].entry_id, ids[5], __ATOMIC_RELAXED);
  publish_next();
  EXPECT_EQ(h.entry_rc(kChannelTopic, ids[0], sub_id), 0);
  EXPECT_EQ(h.entry_rc(kChannelTopic, ids[5], sub_id), 1);
}

TEST_F(PushReceiveTest, DepthBeyondTheRingSendsTheSubscriberBackToTheRequest)
{
  // Too deep for the ring to hold its window plus one receive: not windowed.
  constexpr uint32_t kWideDepth = AGNOCAST_PUSH_RING_SLOTS - AGNOCAST_PROTO_MAX_RECEIVE_NUM + 1;
  int32_t wide_sub = -1;
  ASSERT_EQ(
    h.add_subscriber(kChannelTopic, kChannelNode, kChannelSubPid, kWideDepth, &wide_sub), 0);
  TestChannel wide;
  ASSERT_EQ(attach_channel(h, kChannelSubPid, wide_sub, wide.dup_fd()), 0);
  ReceiveMsgResponse resp{};
  ASSERT_EQ(h.receive(kChannelTopic, wide_sub, &resp, kChannelSubPid), 0);
  ASSERT_FALSE(ring_ipc_pending(wide));

  for (uint32_t i = 0; i < kWideDepth; i++) publish_next();
  EXPECT_EQ(ring_head(wide), kWideDepth);
  EXPECT_FALSE(ring_ipc_pending(wide));

  publish_next();
  EXPECT_EQ(ring_head(wide), kWideDepth);
  EXPECT_EQ(ring_tail(wide), 0U);
  EXPECT_TRUE(ring_ipc_pending(wide));
}

TEST_F(PushReceiveTest, NewPublisherIsMappedThroughTheRequest)
{
  catch_up();
  constexpr pid_t kOtherPubPid = 1002;
  uint64_t other_addr = 0;
  ASSERT_EQ(h.add_process(kOtherPubPid, &other_addr), 0);
  int32_t other_pub = -1;
  ASSERT_EQ(h.add_publisher(kChannelTopic, kChannelNode, kOtherPubPid, 1, &other_pub), 0);

  publish_next();
  EXPECT_EQ(ring_head(ch), 0U);
  EXPECT_TRUE(ring_ipc_pending(ch));

  ReceiveMsgResponse resp{};
  ASSERT_EQ(h.receive(kChannelTopic, sub_id, &resp, kChannelSubPid), 0);
  EXPECT_EQ(resp.entry_num, 1U);
  EXPECT_EQ(resp.pub_shm_num, 1U);
  EXPECT_FALSE(ring_ipc_pending(ch));
}

TEST_F(PushReceiveTest, CallAgainKeepsTheRequestPending)
{
  constexpr uint32_t kDeepDepth = AGNOCAST_PROTO_MAX_RECEIVE_NUM + 5;
  int32_t deep_pub = -1;
  ASSERT_EQ(h.add_publisher(kChannelTopic, kChannelNode, kChannelPubPid, kDeepDepth, &deep_pub), 0);
  int32_t deep_sub = -1;
  ASSERT_EQ(
    h.add_subscriber(kChannelTopic, kChannelNode, kChannelSubPid, kDeepDepth, &deep_sub), 0);
  TestChannel deep;
  ASSERT_EQ(attach_channel(h, kChannelSubPid, deep_sub, deep.dup_fd()), 0);

  for (uint32_t i = 0; i < kDeepDepth; i++) {
    PublishMsgResponse pub_resp{};
    ASSERT_EQ(h.publish(kChannelTopic, deep_pub, pub_addr + i * kMsgStride, &pub_resp), 0);
  }

  ReceiveMsgResponse resp{};
  ASSERT_EQ(h.receive(kChannelTopic, deep_sub, &resp, kChannelSubPid), 0);
  EXPECT_EQ(resp.entry_num, AGNOCAST_PROTO_MAX_RECEIVE_NUM);
  EXPECT_TRUE(resp.call_again);
  EXPECT_TRUE(ring_ipc_pending(deep));

  ASSERT_EQ(h.receive(kChannelTopic, deep_sub, &resp, kChannelSubPid), 0);
  EXPECT_EQ(resp.entry_num, kDeepDepth - AGNOCAST_PROTO_MAX_RECEIVE_NUM);
  EXPECT_FALSE(resp.call_again);
  EXPECT_FALSE(ring_ipc_pending(deep));
}

TEST_F(PushReceiveTest, ImplausibleTailSendsTheSubscriberBackToTheRequest)
{
  catch_up();
  __atomic_store_n(&ch.shm->push.tail, 12345, __ATOMIC_RELEASE);
  const int64_t entry = publish_next();
  EXPECT_EQ(ring_head(ch), 0U);
  EXPECT_TRUE(ring_ipc_pending(ch));
  EXPECT_EQ(h.entry_rc(kChannelTopic, entry, sub_id), 0);
}

TEST_F(PushReceiveTest, SubscriberExitDropsPushedReferences)
{
  catch_up();
  const int64_t entry = publish_next();
  ASSERT_EQ(h.entry_rc(kChannelTopic, entry, sub_id), 1);
  h.disconnect(kChannelSubPid);
  EXPECT_EQ(h.entry_rc(kChannelTopic, entry, sub_id), 0);
}
