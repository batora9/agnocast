// SPDX-License-Identifier: Apache-2.0
#pragma once

/**
 * Unix Domain Socket protocol between Agnocast clients and the Agnocast daemon.
 *
 * Transport
 * ---------
 * SOCK_SEQPACKET (Unix Domain Socket) at AGNOCAST_DAEMON_SOCKET_PATH.
 *
 * SOCK_SEQPACKET is chosen over SOCK_STREAM because it preserves message boundaries:
 * each send()/recv() pair corresponds to exactly one logical request or response,
 * eliminating any need for a length-prefix framing layer.  Unlike SOCK_DGRAM it is
 * connection-oriented and guarantees reliable, in-order delivery within the same host.
 *
 * PID acquisition
 * ---------------
 * After accept() the daemon obtains the connecting client's PID via SO_PEERCRED:
 *
 *   struct ucred cred;
 *   socklen_t cred_len = sizeof(cred);
 *   getsockopt(client_fd, SOL_SOCKET, SO_PEERCRED, &cred, &cred_len);
 *   pid_t client_pid = cred.pid;
 *
 * Because the kernel fills cred.pid, the value cannot be spoofed by the client.
 * Therefore request payloads do NOT carry a pid field; the daemon resolves the
 * caller identity from the socket credential alone.
 *
 * Wire format (one transaction)
 * -----------------------------
 *   Client → Daemon:  RequestHeader  (8 bytes)  + request payload  (payload_size bytes)
 *   Daemon → Client:  ResponseHeader (8 bytes)  + response payload (payload_size bytes)
 *
 * payload_size is 0 for commands that carry no request or response payload.
 * All struct fields are fixed-width integers, inline char arrays, or nested structs
 * that satisfy the same constraint.  No pointer fields are permitted.
 */

#include <stdbool.h>
#include <stdint.h>

/* --------------------------------------------------------------------------
 * Socket path
 * -------------------------------------------------------------------------- */
#define AGNOCAST_DAEMON_SOCKET_PATH "/tmp/agnocast_daemon.sock"

/* Socket send/recv buffer size for daemon UDS connections.
 * Sized above the largest response (GetTopicSubscriberInfoResponse ≈ 811 KB)
 * with margin; both client and server set SO_SNDBUF/SO_RCVBUF to this value
 * on connect/accept. */
#define AGNOCAST_DAEMON_SOCKET_BUF_SIZE (2 * 1024 * 1024)

/* --------------------------------------------------------------------------
 * Protocol-level constants
 *
 * These mirror the values in agnocast_kmod/agnocast.h and must be kept in
 * sync manually.  They are redeclared here so that this header remains
 * self-contained and can be included without kernel headers.
 * -------------------------------------------------------------------------- */
#define AGNOCAST_PROTO_VERSION_BUFFER_LEN 32
#define AGNOCAST_PROTO_NODE_NAME_BUFFER_SIZE 256
#define AGNOCAST_PROTO_TOPIC_NAME_BUFFER_SIZE 256
#define AGNOCAST_PROTO_MAX_RECEIVE_NUM 10
#define AGNOCAST_PROTO_MAX_RELEASE_NUM 3
#define AGNOCAST_PROTO_MAX_PUBLISHER_NUM 1024
#define AGNOCAST_PROTO_MAX_TOPIC_LOCAL_ID 4096
#define AGNOCAST_PROTO_MAX_SUBSCRIBER_NUM \
  (AGNOCAST_PROTO_MAX_TOPIC_LOCAL_ID - AGNOCAST_PROTO_MAX_PUBLISHER_NUM)
#define AGNOCAST_PROTO_MAX_TOPIC_NUM 1024
#define AGNOCAST_PROTO_MAX_SUBSCRIPTION_NUM_PER_PROCESS 256

/* --------------------------------------------------------------------------
 * CommandType
 *
 * Numeric values intentionally match the ioctl sequence numbers defined in
 * agnocast.h (magic byte 0xA6, command N) so that the two can be cross-
 * referenced by number.  Command number 5 is reserved in agnocast.h and is
 * therefore also reserved here.  26 commands are defined in total (1–4, 6–27).
 * -------------------------------------------------------------------------- */
typedef enum {
  AGNOCAST_CMD_GET_VERSION = 1,
  AGNOCAST_CMD_ADD_PROCESS = 2,
  AGNOCAST_CMD_ADD_SUBSCRIBER = 3,
  AGNOCAST_CMD_ADD_PUBLISHER = 4,
  /* 5: reserved — never defined in agnocast.h */
  AGNOCAST_CMD_RELEASE_SUB_REF = 6,
  AGNOCAST_CMD_PUBLISH_MSG = 7,
  AGNOCAST_CMD_RECEIVE_MSG = 8,
  AGNOCAST_CMD_TAKE_MSG = 9,
  AGNOCAST_CMD_GET_SUBSCRIBER_NUM = 10,
  AGNOCAST_CMD_GET_EXIT_PROCESS = 11,
  AGNOCAST_CMD_GET_SUBSCRIBER_QOS = 12,
  AGNOCAST_CMD_GET_PUBLISHER_QOS = 13,
  AGNOCAST_CMD_ADD_BRIDGE = 14,
  AGNOCAST_CMD_REMOVE_BRIDGE = 15,
  AGNOCAST_CMD_GET_PUBLISHER_NUM = 16,
  AGNOCAST_CMD_REMOVE_SUBSCRIBER = 17,
  AGNOCAST_CMD_REMOVE_PUBLISHER = 18,
  AGNOCAST_CMD_CHECK_AND_REQUEST_BRIDGE_SHUTDOWN = 19,
  AGNOCAST_CMD_GET_TOPIC_LIST = 20,
  AGNOCAST_CMD_GET_TOPIC_SUBSCRIBER_INFO = 21,
  AGNOCAST_CMD_GET_TOPIC_PUBLISHER_INFO = 22,
  AGNOCAST_CMD_GET_NODE_SUBSCRIBER_TOPICS = 23,
  AGNOCAST_CMD_GET_NODE_PUBLISHER_TOPICS = 24,
  AGNOCAST_CMD_SET_ROS2_SUBSCRIBER_NUM = 25,
  AGNOCAST_CMD_SET_ROS2_PUBLISHER_NUM = 26,
  AGNOCAST_CMD_NOTIFY_BRIDGE_SHUTDOWN = 27,
  /* Daemon-only commands. They have no ioctl counterpart, so they are numbered
   * well clear of the range agnocast.h uses. */
  AGNOCAST_CMD_ATTACH_SUBSCRIBER_CHANNEL = 64,
  /* Rebuilding the daemon's state from its clients after a restart; see
   * "Daemon restart recovery" below. */
  AGNOCAST_CMD_RESTORE_PROCESS = 65,
  AGNOCAST_CMD_RESTORE_MAPPINGS = 66,
  AGNOCAST_CMD_RESTORE_PUBLISHER = 67,
  AGNOCAST_CMD_RESTORE_SUBSCRIBER = 68,
  AGNOCAST_CMD_RESTORE_ENTRIES = 69,
  AGNOCAST_CMD_RESTORE_DONE = 70,
  AGNOCAST_CMD_GET_RECOVERY_STATUS = 71,
  /* Names the daemon instance, so a client can tell whether a connection it
   * opens reaches the daemon its first connection does. See "Connections of
   * one process" below. */
  AGNOCAST_CMD_GET_INSTANCE = 72,
  /* Runs the connection's handler at the scheduling priority of the client
   * thread the connection belongs to. See "Handler priority" below. */
  AGNOCAST_CMD_BIND_THREAD = 73,
} CommandType;

/* --------------------------------------------------------------------------
 * Framing headers
 *
 * Both headers are exactly 8 bytes (two 32-bit fields, naturally aligned).
 * No implicit padding is introduced by any compiler that follows the C/C++
 * alignment rules for fixed-width integer types.
 * -------------------------------------------------------------------------- */

struct RequestHeader
{
  uint32_t command;      /* CommandType cast to uint32_t */
  uint32_t payload_size; /* byte count of the payload that follows; 0 if none */
};

struct ResponseHeader
{
  int32_t error_code;    /* 0 on success; positive errno value on failure */
  uint32_t payload_size; /* byte count of the payload that follows; 0 if none */
};

/* --------------------------------------------------------------------------
 * Benchmark timing trailer (optional)
 *
 * A daemon built with AGNOCAST_BENCH_TIMING appends this block after the
 * response payload so that a client can split the round trip it observes into
 * "waiting for the daemon to be scheduled" and "work the daemon actually did".
 * All stamps are CLOCK_MONOTONIC nanoseconds, which is system-wide and
 * therefore directly comparable against the client's own stamps.
 *
 * The trailer is detected by the magic value rather than by size, so a daemon
 * and a client may be built with different settings without corrupting the
 * framing: a client that does not expect it simply lets the extra bytes be
 * truncated, and a client that does expect it sees a zeroed buffer (magic
 * mismatch) when the daemon does not send one.
 * -------------------------------------------------------------------------- */
#define AGNOCAST_BENCH_TRAILER_MAGIC 0x41474254u /* "AGBT" */

struct BenchTimingTrailer
{
  uint32_t magic;
  uint32_t _pad;
  int64_t recv_ns; /* recv() for this request returned */
  int64_t work_ns; /* handler passed dispatch and acquired its locks; 0 if unstamped */
  int64_t send_ns; /* immediately before the reply is written to the socket */
  /* PUBLISH_MSG only, 0 otherwise: the daemon's subscriber-notification loop.
   * notify_end_ns is right after the last mq_send(). */
  int64_t notify_begin_ns;
  int64_t notify_end_ns;
};

/* --------------------------------------------------------------------------
 * Shared payload types (no pointer fields)
 * -------------------------------------------------------------------------- */

/* Equivalent of agnocast.h::publisher_shm_info using fixed-width types.
 *
 * Layout (24 bytes, alignment 8):
 *   offset  0: pid        (4 bytes)
 *   offset  4: _pad       (4 bytes) — aligns shm_addr to an 8-byte boundary
 *   offset  8: shm_addr   (8 bytes)
 *   offset 16: shm_size   (8 bytes)
 */
struct AgnocastPublisherShmInfo
{
  int32_t pid;   /* local PID of the publisher */
  uint32_t _pad; /* explicit: aligns shm_addr to 8-byte boundary */
  uint64_t shm_addr;
  uint64_t shm_size;
};

/* Equivalent of agnocast.h::exit_subscription_mq_info with an inline topic name.
 *
 * Layout (260 bytes, alignment 4):
 *   offset   0: topic_name    (256 bytes)
 *   offset 256: subscriber_id (4 bytes)
 */
struct AgnocastExitSubscriptionInfo
{
  char topic_name[AGNOCAST_PROTO_TOPIC_NAME_BUFFER_SIZE];
  int32_t subscriber_id; /* topic_local_id_t */
};

/* Equivalent of agnocast.h::topic_info_ret with an inline node name.
 *
 * Layout (264 bytes, alignment 4):
 *   offset   0: node_name           (256 bytes)
 *   offset 256: qos_depth           (4 bytes)
 *   offset 260: qos_is_transient_local (1 byte)
 *   offset 261: qos_is_reliable        (1 byte)
 *   offset 262: is_bridge              (1 byte)
 *   offset 263: _pad                   (1 byte) — rounds size to multiple of 4
 */
struct AgnocastTopicInfoEntry
{
  char node_name[AGNOCAST_PROTO_NODE_NAME_BUFFER_SIZE];
  uint32_t qos_depth;
  bool qos_is_transient_local;
  bool qos_is_reliable;
  bool is_bridge;
  uint8_t _pad; /* explicit: rounds struct size to a multiple of 4 for array use */
};

/* --------------------------------------------------------------------------
 * Per-command payload structs
 *
 * Naming: <PascalCase>Request / <PascalCase>Response.
 * Commands with no payload in one direction have no corresponding struct;
 * the payload_size field in the header is 0.
 *
 * Conversion from ioctl:
 *   struct name_info { const char *ptr; uint64_t len; }
 *     → inline char array of the appropriate BUFFER_SIZE constant
 *   userspace buffer address + size (e.g. subscriber_ids_buffer_addr)
 *     → inline fixed-size array in the response
 * -------------------------------------------------------------------------- */

/* ---- AGNOCAST_CMD_GET_VERSION (1) ---- */
/* Request: no payload */
struct GetVersionResponse
{
  char version[AGNOCAST_PROTO_VERSION_BUFFER_LEN];
};

/* ---- AGNOCAST_CMD_ADD_PROCESS (2) ---- */
/* The client PID is obtained by the daemon via SO_PEERCRED; not in the payload.
 *
 * Layout (8 bytes, alignment 4):
 *   offset 0: is_performance_bridge_manager (1 byte)
 *   offset 1: _pad[3]                       (3 bytes)
 *   offset 4: domain_id                     (4 bytes)
 */
struct AddProcessRequest
{
  bool is_performance_bridge_manager;
  uint8_t _pad[3]; /* explicit: rounds struct to 4 bytes */
  uint32_t domain_id;
};

/* Layout (32 bytes, alignment 8):
 *   offset  0: shm_addr                        (8 bytes)
 *   offset  8: shm_size                        (8 bytes)
 *   offset 16: unlink_daemon_exist             (1 byte)
 *   offset 17: performance_bridge_daemon_exist (1 byte)
 *   offset 18: discovery_agent_exist           (1 byte)
 *   offset 19: _pad[5]                         (5 bytes) — rounds to 24 bytes
 */
struct AddProcessResponse
{
  uint64_t shm_addr;
  uint64_t shm_size;
  bool unlink_daemon_exist;
  bool performance_bridge_daemon_exist;
  bool discovery_agent_exist;
  uint8_t _pad[5]; /* explicit: rounds struct to a multiple of 8 */
};

/* ---- AGNOCAST_CMD_ADD_SUBSCRIBER (3) ---- */
/* Layout (524 bytes, alignment 4):
 *   offset   0: topic_name              (256 bytes)
 *   offset 256: node_name               (256 bytes)
 *   offset 512: qos_depth               (4 bytes)
 *   offset 516: qos_is_transient_local  (1 byte)
 *   offset 517: qos_is_reliable         (1 byte)
 *   offset 518: is_take_sub             (1 byte)
 *   offset 519: ignore_local_publications (1 byte)
 *   offset 520: is_bridge               (1 byte)
 *   offset 521: _pad[3]                 (3 bytes) — rounds to 524, multiple of 4
 */
struct AddSubscriberRequest
{
  char topic_name[AGNOCAST_PROTO_TOPIC_NAME_BUFFER_SIZE];
  char node_name[AGNOCAST_PROTO_NODE_NAME_BUFFER_SIZE];
  uint32_t qos_depth;
  bool qos_is_transient_local;
  bool qos_is_reliable;
  bool is_take_sub;
  bool ignore_local_publications;
  bool is_bridge;
  uint8_t _pad[3]; /* explicit: rounds struct to a multiple of 4 */
};

struct AddSubscriberResponse
{
  int32_t subscriber_id; /* topic_local_id_t */
  char mq_topic_name[AGNOCAST_PROTO_TOPIC_NAME_BUFFER_SIZE];
  uint32_t _pad;
  /* Where the subscriber's receives start (it gets only newer entries). The
   * client reports it back after a daemon restart if it received nothing. */
  int64_t latest_received_entry_id;
};

/* ---- AGNOCAST_CMD_ADD_PUBLISHER (4) ---- */
/* Layout (520 bytes, alignment 4):
 *   offset   0: topic_name             (256 bytes)
 *   offset 256: node_name              (256 bytes)
 *   offset 512: qos_depth              (4 bytes)
 *   offset 516: qos_is_transient_local (1 byte)
 *   offset 517: is_bridge              (1 byte)
 *   offset 518: _pad[2]                (2 bytes) — rounds to 520, multiple of 4
 */
struct AddPublisherRequest
{
  char topic_name[AGNOCAST_PROTO_TOPIC_NAME_BUFFER_SIZE];
  char node_name[AGNOCAST_PROTO_NODE_NAME_BUFFER_SIZE];
  uint32_t qos_depth;
  bool qos_is_transient_local;
  bool is_bridge;
  uint8_t _pad[2]; /* explicit: rounds struct to a multiple of 4 */
};

struct AddPublisherResponse
{
  int32_t publisher_id; /* topic_local_id_t */
  char mq_topic_name[AGNOCAST_PROTO_TOPIC_NAME_BUFFER_SIZE];
};

/* ---- AGNOCAST_CMD_RELEASE_SUB_REF (6) ---- */
/* Layout (272 bytes, alignment 8):
 *   offset   0: topic_name  (256 bytes)
 *   offset 256: pubsub_id   (4 bytes)
 *   offset 260: _pad        (4 bytes) — aligns entry_id to 8-byte boundary
 *   offset 264: entry_id    (8 bytes)
 */
struct ReleaseSubRefRequest
{
  char topic_name[AGNOCAST_PROTO_TOPIC_NAME_BUFFER_SIZE];
  int32_t pubsub_id; /* topic_local_id_t */
  uint32_t _pad;     /* explicit: aligns entry_id to 8-byte boundary */
  int64_t entry_id;
};
/* Response: no payload */

/* ---- AGNOCAST_CMD_PUBLISH_MSG (7) ---- */
/* Layout of request (272 bytes, alignment 8):
 *   offset   0: topic_name           (256 bytes)
 *   offset 256: publisher_id         (4 bytes)
 *   offset 260: _pad                 (4 bytes) — aligns msg_virtual_address to 8
 *   offset 264: msg_virtual_address  (8 bytes)
 *
 * The subscriber_ids_buffer_addr/size in the ioctl is a userspace pointer pair;
 * subscriber IDs are returned inline in the response instead.
 * Maximum response size ≈ 12 KB (MAX_SUBSCRIBER_NUM × 4 bytes).
 *
 * Unlike the kernel module, the daemon wakes the subscribers itself (mq_send on
 * each subscriber's notification queue) before replying. subscriber_num and
 * subscriber_ids report who was notified; the client must not notify again.
 */
struct PublishMsgRequest
{
  char topic_name[AGNOCAST_PROTO_TOPIC_NAME_BUFFER_SIZE];
  int32_t publisher_id; /* topic_local_id_t */
  uint32_t _pad;        /* explicit: aligns msg_virtual_address to 8-byte boundary */
  uint64_t msg_virtual_address;
};

struct PublishMsgResponse
{
  int64_t entry_id;
  uint32_t subscriber_num;
  uint32_t released_num;
  uint64_t released_addrs[AGNOCAST_PROTO_MAX_RELEASE_NUM];
  int32_t subscriber_ids[AGNOCAST_PROTO_MAX_SUBSCRIBER_NUM];
};

/* ---- AGNOCAST_CMD_RECEIVE_MSG (8) ---- */
/* The pub_shm_info_addr/size in the ioctl is a userspace pointer pair;
 * publisher shm infos are returned inline in the response.
 * Maximum response size ≈ 25 KB.
 *
 * Layout of response (24792 bytes, alignment 8):
 *   offset   0: entry_num        (2 bytes)
 *   offset   2: call_again       (1 byte)
 *   offset   3: _pad1[5]         (5 bytes) — aligns entry_ids to 8-byte boundary
 *   offset   8: entry_ids[10]    (80 bytes)
 *   offset  88: entry_addrs[10]  (80 bytes)
 *   offset 168: publisher_ids[10] (40 bytes)
 *   offset 208: pub_shm_num      (4 bytes)
 *   offset 212: _pad2            (4 bytes) — aligns pub_shm_infos to 8-byte boundary
 *   offset 216: pub_shm_infos[1024] (24576 bytes)
 */
struct ReceiveMsgRequest
{
  char topic_name[AGNOCAST_PROTO_TOPIC_NAME_BUFFER_SIZE];
  int32_t subscriber_id; /* topic_local_id_t */
};

struct ReceiveMsgResponse
{
  uint16_t entry_num;
  bool call_again;
  uint8_t _pad1[5]; /* explicit: aligns entry_ids to 8-byte boundary */
  int64_t entry_ids[AGNOCAST_PROTO_MAX_RECEIVE_NUM];
  uint64_t entry_addrs[AGNOCAST_PROTO_MAX_RECEIVE_NUM];
  /* The publisher of each entry: a client keeps the newest entry it got from
   * each publisher, which identifies a publish whose reply was lost. */
  int32_t publisher_ids[AGNOCAST_PROTO_MAX_RECEIVE_NUM];
  uint32_t pub_shm_num;
  uint32_t _pad2; /* explicit: aligns pub_shm_infos to 8-byte boundary */
  struct AgnocastPublisherShmInfo pub_shm_infos[AGNOCAST_PROTO_MAX_PUBLISHER_NUM];
};

/* ---- AGNOCAST_CMD_TAKE_MSG (9) ---- */
/* Layout of request (264 bytes, alignment 4):
 *   offset   0: topic_name        (256 bytes)
 *   offset 256: subscriber_id     (4 bytes)
 *   offset 260: allow_same_message (1 byte)
 *   offset 261: _pad[3]           (3 bytes) — rounds to 264, multiple of 4
 *
 * Layout of response (24600 bytes, alignment 8):
 *   offset  0: addr          (8 bytes)
 *   offset  8: entry_id      (8 bytes)
 *   offset 16: pub_shm_num   (4 bytes)
 *   offset 20: publisher_id  (4 bytes)
 *   offset 24: pub_shm_infos[1024] (24576 bytes)
 */
struct TakeMsgRequest
{
  char topic_name[AGNOCAST_PROTO_TOPIC_NAME_BUFFER_SIZE];
  int32_t subscriber_id; /* topic_local_id_t */
  bool allow_same_message;
  uint8_t _pad[3]; /* explicit: rounds struct to a multiple of 4 */
};

struct TakeMsgResponse
{
  uint64_t addr;
  int64_t entry_id;
  uint32_t pub_shm_num;
  int32_t publisher_id; /* of the entry, as in ReceiveMsgResponse */
  struct AgnocastPublisherShmInfo pub_shm_infos[AGNOCAST_PROTO_MAX_PUBLISHER_NUM];
};

/* ---- AGNOCAST_CMD_GET_SUBSCRIBER_NUM (10) ---- */
struct GetSubscriberNumRequest
{
  char topic_name[AGNOCAST_PROTO_TOPIC_NAME_BUFFER_SIZE];
};

/* Layout (16 bytes, alignment 4):
 *   offset  0: other_process_subscriber_num (4 bytes)
 *   offset  4: same_process_subscriber_num  (4 bytes)
 *   offset  8: ros2_subscriber_num          (4 bytes)
 *   offset 12: a2r_bridge_exist             (1 byte)
 *   offset 13: r2a_bridge_exist             (1 byte)
 *   offset 14: _pad[2]                      (2 bytes) — rounds to 16, multiple of 4
 */
struct GetSubscriberNumResponse
{
  uint32_t other_process_subscriber_num;
  uint32_t same_process_subscriber_num;
  uint32_t ros2_subscriber_num;
  bool a2r_bridge_exist;
  bool r2a_bridge_exist;
  uint8_t _pad[2]; /* explicit: rounds struct to a multiple of 4 */
};

/* ---- AGNOCAST_CMD_GET_EXIT_PROCESS (11) ---- */
/* Client PID is obtained from SO_PEERCRED; not in the request payload.
 * The subscription_mq_info_buffer_addr/size in the ioctl is a userspace pointer
 * pair; subscription info is returned inline.
 * Maximum response size ≈ 66 KB.
 *
 * Layout of response (66572 bytes, alignment 4):
 *   offset  0: daemon_should_exit          (1 byte)
 *   offset  1: _pad[3]                     (3 bytes) — aligns pid to 4-byte boundary
 *   offset  4: pid                         (4 bytes)
 *   offset  8: subscription_mq_info_num    (4 bytes)
 *   offset 12: subscription_mq_infos[256]  (66560 bytes)
 */
/* Request: no payload */
struct GetExitProcessResponse
{
  bool daemon_should_exit;
  uint8_t _pad[3]; /* explicit: aligns pid to 4-byte boundary */
  int32_t pid;     /* pid_t */
  uint32_t subscription_mq_info_num;
  struct AgnocastExitSubscriptionInfo
    subscription_mq_infos[AGNOCAST_PROTO_MAX_SUBSCRIPTION_NUM_PER_PROCESS];
};

/* ---- AGNOCAST_CMD_GET_SUBSCRIBER_QOS (12) ---- */
struct GetSubscriberQosRequest
{
  char topic_name[AGNOCAST_PROTO_TOPIC_NAME_BUFFER_SIZE];
  int32_t subscriber_id; /* topic_local_id_t */
};

/* Layout (8 bytes, alignment 4):
 *   offset 0: depth              (4 bytes)
 *   offset 4: is_transient_local (1 byte)
 *   offset 5: is_reliable        (1 byte)
 *   offset 6: _pad[2]            (2 bytes) — rounds to 8, multiple of 4
 */
struct GetSubscriberQosResponse
{
  uint32_t depth;
  bool is_transient_local;
  bool is_reliable;
  uint8_t _pad[2]; /* explicit: rounds struct to a multiple of 4 */
};

/* ---- AGNOCAST_CMD_GET_PUBLISHER_QOS (13) ---- */
struct GetPublisherQosRequest
{
  char topic_name[AGNOCAST_PROTO_TOPIC_NAME_BUFFER_SIZE];
  int32_t publisher_id; /* topic_local_id_t */
};

/* Layout (8 bytes, alignment 4):
 *   offset 0: depth              (4 bytes)
 *   offset 4: is_transient_local (1 byte)
 *   offset 5: _pad[3]            (3 bytes) — rounds to 8, multiple of 4
 */
struct GetPublisherQosResponse
{
  uint32_t depth;
  bool is_transient_local;
  uint8_t _pad[3]; /* explicit: rounds struct to a multiple of 4 */
};

/* ---- AGNOCAST_CMD_ADD_BRIDGE (14) ---- */
struct AddBridgeRequest
{
  char topic_name[AGNOCAST_PROTO_TOPIC_NAME_BUFFER_SIZE];
  bool is_r2a;
  uint8_t _pad[3]; /* explicit: rounds struct to a multiple of 4 */
};

/* Layout (8 bytes, alignment 4):
 *   offset 0: pid      (4 bytes)
 *   offset 4: has_r2a  (1 byte)
 *   offset 5: has_a2r  (1 byte)
 *   offset 6: _pad[2]  (2 bytes) — rounds to 8, multiple of 4
 */
struct AddBridgeResponse
{
  int32_t pid; /* PID of the existing bridge owner; 0 if none */
  bool has_r2a;
  bool has_a2r;
  uint8_t _pad[2]; /* explicit: rounds struct to a multiple of 4 */
};

/* ---- AGNOCAST_CMD_REMOVE_BRIDGE (15) ---- */
struct RemoveBridgeRequest
{
  char topic_name[AGNOCAST_PROTO_TOPIC_NAME_BUFFER_SIZE];
  bool is_r2a;
  uint8_t _pad[3]; /* explicit: rounds struct to a multiple of 4 */
};
/* Response: no payload */

/* ---- AGNOCAST_CMD_GET_PUBLISHER_NUM (16) ---- */
struct GetPublisherNumRequest
{
  char topic_name[AGNOCAST_PROTO_TOPIC_NAME_BUFFER_SIZE];
};

/* Layout (12 bytes, alignment 4):
 *   offset  0: publisher_num      (4 bytes)
 *   offset  4: ros2_publisher_num (4 bytes)
 *   offset  8: r2a_bridge_exist   (1 byte)
 *   offset  9: a2r_bridge_exist   (1 byte)
 *   offset 10: _pad[2]            (2 bytes) — rounds to 12, multiple of 4
 */
struct GetPublisherNumResponse
{
  uint32_t publisher_num;
  uint32_t ros2_publisher_num;
  bool r2a_bridge_exist;
  bool a2r_bridge_exist;
  uint8_t _pad[2]; /* explicit: rounds struct to a multiple of 4 */
};

/* ---- AGNOCAST_CMD_REMOVE_SUBSCRIBER (17) ---- */
struct RemoveSubscriberRequest
{
  char topic_name[AGNOCAST_PROTO_TOPIC_NAME_BUFFER_SIZE];
  int32_t subscriber_id; /* topic_local_id_t */
};
/* Response: no payload */

/* ---- AGNOCAST_CMD_REMOVE_PUBLISHER (18) ---- */
struct RemovePublisherRequest
{
  char topic_name[AGNOCAST_PROTO_TOPIC_NAME_BUFFER_SIZE];
  int32_t publisher_id; /* topic_local_id_t */
};
/* Response: no payload */

/* ---- AGNOCAST_CMD_CHECK_AND_REQUEST_BRIDGE_SHUTDOWN (19) ---- */
/* Request: no payload */
struct CheckAndRequestBridgeShutdownResponse
{
  bool should_shutdown;
  uint8_t _pad[3]; /* explicit: rounds struct to 4 bytes */
};

/* ---- AGNOCAST_CMD_GET_TOPIC_LIST (20) ---- */
/* The topic_name_buffer_addr/size in the ioctl is a userspace pointer pair;
 * topic names are returned as a flat 2-D inline array.
 * Maximum response size = MAX_TOPIC_NUM × TOPIC_NAME_BUFFER_SIZE = 256 KB + 4 bytes.
 * Client and daemon set SO_RCVBUF/SO_SNDBUF to AGNOCAST_DAEMON_SOCKET_BUF_SIZE
 * on connect/accept so large responses fit without truncation.
 */
/* Request: no payload */
struct GetTopicListResponse
{
  uint32_t topic_num;
  char topic_names[AGNOCAST_PROTO_MAX_TOPIC_NUM][AGNOCAST_PROTO_TOPIC_NAME_BUFFER_SIZE];
};

/* ---- AGNOCAST_CMD_GET_TOPIC_SUBSCRIBER_INFO (21) ---- */
/* The topic_info_ret_buffer_addr/size in the ioctl is a userspace pointer pair;
 * entries are returned inline.
 * Maximum response size ≈ MAX_SUBSCRIBER_NUM × 264 bytes ≈ 811 KB if the
 * unused slots are sent. The daemon sends only entry_num used entries so the
 * seqpacket fits in net.core.wmem_max.
 */
struct GetTopicSubscriberInfoRequest
{
  char topic_name[AGNOCAST_PROTO_TOPIC_NAME_BUFFER_SIZE];
};

struct GetTopicSubscriberInfoResponse
{
  uint32_t entry_num;
  struct AgnocastTopicInfoEntry entries[AGNOCAST_PROTO_MAX_SUBSCRIBER_NUM];
};

/* ---- AGNOCAST_CMD_GET_TOPIC_PUBLISHER_INFO (22) ---- */
/* Maximum response size ≈ MAX_PUBLISHER_NUM × 264 bytes ≈ 270 KB. */
struct GetTopicPublisherInfoRequest
{
  char topic_name[AGNOCAST_PROTO_TOPIC_NAME_BUFFER_SIZE];
};

struct GetTopicPublisherInfoResponse
{
  uint32_t entry_num;
  struct AgnocastTopicInfoEntry entries[AGNOCAST_PROTO_MAX_PUBLISHER_NUM];
};

/* ---- AGNOCAST_CMD_GET_NODE_SUBSCRIBER_TOPICS (23) ---- */
/* The topic_name_buffer_addr/size in the ioctl is a userspace pointer pair;
 * topic names are returned as a flat 2-D inline array.
 * Maximum response size = MAX_TOPIC_NUM × TOPIC_NAME_BUFFER_SIZE = 256 KB + 4 bytes.
 */
struct GetNodeSubscriberTopicsRequest
{
  char node_name[AGNOCAST_PROTO_NODE_NAME_BUFFER_SIZE];
};

struct GetNodeTopicsResponse
{
  uint32_t topic_num;
  char topic_names[AGNOCAST_PROTO_MAX_TOPIC_NUM][AGNOCAST_PROTO_TOPIC_NAME_BUFFER_SIZE];
};

/* ---- AGNOCAST_CMD_GET_NODE_PUBLISHER_TOPICS (24) ---- */
/* Response shares GetNodeTopicsResponse with AGNOCAST_CMD_GET_NODE_SUBSCRIBER_TOPICS. */
struct GetNodePublisherTopicsRequest
{
  char node_name[AGNOCAST_PROTO_NODE_NAME_BUFFER_SIZE];
};

/* ---- AGNOCAST_CMD_SET_ROS2_SUBSCRIBER_NUM (25) ---- */
struct SetRos2SubscriberNumRequest
{
  char topic_name[AGNOCAST_PROTO_TOPIC_NAME_BUFFER_SIZE];
  uint32_t ros2_subscriber_num;
};
/* Response: no payload */

/* ---- AGNOCAST_CMD_SET_ROS2_PUBLISHER_NUM (26) ---- */
struct SetRos2PublisherNumRequest
{
  char topic_name[AGNOCAST_PROTO_TOPIC_NAME_BUFFER_SIZE];
  uint32_t ros2_publisher_num;
};
/* Response: no payload */

/* ---- AGNOCAST_CMD_NOTIFY_BRIDGE_SHUTDOWN (27) ---- */
/* Request: no payload */
/* Response: no payload */

/* ---- AGNOCAST_CMD_ATTACH_SUBSCRIBER_CHANNEL (64) ---- */
/* Shares one AgnocastSubscriberChannel between a subscriber and the daemon.
 *
 * The subscriber creates a memfd of exactly sizeof(AgnocastSubscriberChannel),
 * writes the magic, seals it against shrinking and growing, and attaches it
 * with SCM_RIGHTS. The daemon maps it and keeps the mapping until the
 * subscriber is removed or its process exits. The seal is what lets the daemon
 * touch client-provided memory: without it the client could truncate the file
 * and turn the daemon's next access into SIGBUS.
 *
 * Everything in the channel is writable by the subscriber, so the daemon reads
 * only the fields the subscriber owns and never trusts their values: indices
 * are clamped and entry ids are looked up before use.
 */
struct AttachSubscriberChannelRequest
{
  char topic_name[AGNOCAST_PROTO_TOPIC_NAME_BUFFER_SIZE];
  int32_t subscriber_id; /* topic_local_id_t */
};
/* Response: no payload */

#define AGNOCAST_SUB_CHANNEL_MAGIC 0x41474348u /* "AGCH" */

/* Receive results the daemon computed at publish time, so a woken subscriber
 * reads its messages here instead of sending AGNOCAST_CMD_RECEIVE_MSG.
 *
 * Under the topic lock of each publish, the daemon runs the subscriber's
 * receive (taking the references and advancing latest_received_entry_id),
 * appends the results, advances head, and then writes the eventfd. The
 * subscriber consumes slots and advances tail.
 *
 * The unread slots are a keep-last window: when a push would leave more than
 * the subscriber's depth unread, the daemon drops the oldest unread slots and
 * clears their references, as a DDS reader history overwrites its oldest
 * sample. Both sides move tail only by compare-and-swap, so each slot goes to
 * exactly one of them: the subscriber uses the slots it read only if its swap
 * succeeds, and the daemon clears a reference only after its own swap took
 * that slot. A subscriber whose depth does not fit the ring
 * (depth + AGNOCAST_PROTO_MAX_RECEIVE_NUM > AGNOCAST_PUSH_RING_SLOTS) is not
 * windowed; for it a full depth still sends it back to the request.
 *
 * ipc_pending sends the subscriber back to the request. The daemon sets it
 * whenever a result cannot travel in the ring (the ring is full for a
 * subscriber that is not windowed, a new publisher's memory has to be mapped
 * first, more than AGNOCAST_PROTO_MAX_RECEIVE_NUM entries are due) and pushes nothing
 * while it is set; only a completed AGNOCAST_CMD_RECEIVE_MSG clears it. Every
 * slot is therefore older than whatever the request returns, provided the
 * subscriber loads ipc_pending before head and empties the ring before
 * sending the request. It starts set, so the first receive (and any
 * transient-local history) always goes through the request. */
#define AGNOCAST_PUSH_RING_SLOTS 64

struct AgnocastPushSlot
{
  int64_t entry_id;
  uint64_t entry_addr;
  int32_t publisher_id;
  uint32_t _pad;
};

struct AgnocastPushRing
{
  uint64_t head;        /* written by the daemon: next slot to fill */
  uint32_t ipc_pending; /* written by the daemon */
  uint8_t _pad0[52];
  uint64_t tail; /* next slot to consume; the subscriber (consuming) and the
                    daemon (dropping) move it, only by compare-and-swap */
  uint8_t _pad1[56];
  struct AgnocastPushSlot slots[AGNOCAST_PUSH_RING_SLOTS];
};

/* Releases the subscriber has not reported yet, instead of one
 * AGNOCAST_CMD_RELEASE_SUB_REF round trip each. The subscriber appends the
 * entry id and advances head; the daemon consumes them under the topic lock
 * before anything that reads the reference bits (publish, take, publisher
 * removal, exit cleanup). Deferring a release to the next publish loses
 * nothing: a publish is the only place memory is handed back to a publisher.
 * When the ring is full the subscriber falls back to the request. */
#define AGNOCAST_RELEASE_RING_SLOTS 256

struct AgnocastReleaseRing
{
  uint64_t head; /* written by the subscriber: next slot to fill */
  uint8_t _pad0[56];
  uint64_t tail; /* written by the daemon: next slot to consume */
  uint8_t _pad1[56];
  int64_t entry_ids[AGNOCAST_RELEASE_RING_SLOTS];
};

/* Cross-process fields are accessed only through __atomic builtins, so the
 * layout stays plain C and both sides agree on it. */
struct AgnocastSubscriberChannel
{
  uint32_t magic; /* AGNOCAST_SUB_CHANNEL_MAGIC, written by the subscriber */
  uint32_t _pad[15];
  struct AgnocastPushRing push;
  struct AgnocastReleaseRing release;
};

/* --------------------------------------------------------------------------
 * Daemon restart recovery
 *
 * The daemon keeps its metadata on its heap and does not persist it. Every
 * piece of it is known to a live client, so a restarted daemon rebuilds it
 * from what the clients report:
 *
 *   registrations          the process that made them
 *   a publisher's entries  the publisher (those it was not told to free), and
 *                          a subscriber that holds one
 *   reference bits         the subscriber holding the message
 *   receive positions      the subscriber (the last entry handed to the user)
 *   the next entry id      one above the largest id anyone reports
 *
 * What no live client knows is either the state of a process that died, or
 * the effect of a request whose reply never arrived: dropping it is correct.
 * The daemon writes only the pids of its clients to AGNOCAST_DAEMON_STATE_PATH
 * (before answering a registration). A daemon that finds live ones there
 * waits (the grace period) until each has restored or is known to be dead,
 * and serves nothing else meanwhile, so nothing is handed back to a publisher
 * while a subscriber that holds it has not reported yet.
 *
 * A client restores with RESTORE_PROCESS, RESTORE_MAPPINGS, RESTORE_PUBLISHER
 * and RESTORE_SUBSCRIBER (each followed by RESTORE_ENTRIES), may replay
 * ADD_BRIDGE, SET_ROS2_*_NUM and ATTACH_SUBSCRIBER_CHANNEL, and ends with
 * RESTORE_DONE. A publish whose reply was lost is repeated with the same
 * message address, which identifies it: the daemon answers it from the entry
 * it already has instead of adding a second one.
 * -------------------------------------------------------------------------- */
#define AGNOCAST_DAEMON_STATE_PATH "/tmp/agnocast_daemon.state"

#define AGNOCAST_PROTO_RESTORE_BATCH 16

/* ---- AGNOCAST_CMD_RESTORE_PROCESS (65) ---- */
struct RestoreProcessRequest
{
  uint64_t shm_addr; /* the pool this process was given and has mapped */
  uint32_t domain_id;
  bool is_performance_bridge_manager;
  uint8_t _pad[3];
};
/* Response: no payload. EBUSY when no recovery is going on. */

/* ---- AGNOCAST_CMD_RESTORE_MAPPINGS (66) ---- */
struct AgnocastRestoreMapping
{
  int32_t pid; /* the pool's owner */
  uint32_t _pad;
  uint64_t shm_addr;
};

struct RestoreMappingsRequest
{
  uint32_t mapping_num;
  uint32_t _pad;
  struct AgnocastRestoreMapping mappings[AGNOCAST_PROTO_RESTORE_BATCH];
};

/* ---- AGNOCAST_CMD_RESTORE_PUBLISHER (67) ---- */
struct RestorePublisherRequest
{
  char topic_name[AGNOCAST_PROTO_TOPIC_NAME_BUFFER_SIZE];
  char node_name[AGNOCAST_PROTO_NODE_NAME_BUFFER_SIZE];
  int32_t publisher_id;
  uint32_t qos_depth;
  int64_t last_entry_id; /* the newest id it was given, -1 if none */
  bool qos_is_transient_local;
  bool is_bridge;
  uint8_t _pad[6];
};

/* ---- AGNOCAST_CMD_RESTORE_SUBSCRIBER (68) ----
 * The notification eventfd travels with SCM_RIGHTS, as with ADD_SUBSCRIBER. */
struct RestoreSubscriberRequest
{
  char topic_name[AGNOCAST_PROTO_TOPIC_NAME_BUFFER_SIZE];
  char node_name[AGNOCAST_PROTO_NODE_NAME_BUFFER_SIZE];
  int32_t subscriber_id;
  uint32_t qos_depth;
  int64_t latest_received_entry_id;
  bool qos_is_transient_local;
  bool qos_is_reliable;
  bool is_take_sub;
  bool ignore_local_publications;
  bool is_bridge;
  uint8_t _pad[3];
};

/* ---- AGNOCAST_CMD_RESTORE_ENTRIES (69) ---- */
enum AgnocastRestoreEntryKind {
  /* A publisher's entry it has not been told to free. */
  AGNOCAST_RESTORE_ENTRY_PUBLISHED = 0,
  /* A message a publisher asked to publish without getting the reply
   * (entry_id is -1): the daemon may have committed it. */
  AGNOCAST_RESTORE_ENTRY_PENDING = 1,
  /* An entry a subscriber holds a reference to. */
  AGNOCAST_RESTORE_ENTRY_HELD = 2,
  /* The newest entry a subscriber was handed from one publisher, held or not
   * (pubsub_id names the subscriber, entries[i] one per publisher). A
   * publisher has at most one publish without a reply, and it is that
   * publisher's newest entry if it was committed, so this tells the daemon
   * whether and under which id it was, and repeating it delivers nothing
   * twice. */
  AGNOCAST_RESTORE_ENTRY_DELIVERED = 3,
};

struct AgnocastRestoreEntry
{
  int64_t entry_id;
  uint64_t addr;
};

struct RestoreEntriesRequest
{
  char topic_name[AGNOCAST_PROTO_TOPIC_NAME_BUFFER_SIZE];
  int32_t pubsub_id;
  uint32_t kind; /* AgnocastRestoreEntryKind */
  uint32_t entry_num;
  uint32_t _pad;
  struct AgnocastRestoreEntry entries[AGNOCAST_PROTO_RESTORE_BATCH];
};

/* ---- AGNOCAST_CMD_RESTORE_DONE (70) ---- no payload either way */

/* --------------------------------------------------------------------------
 * Connections of one process
 *
 * A process may open more than one connection (AGNOCAST_DAEMON_CONN_PER_THREAD
 * gives each thread its own for the frequent requests). The daemon treats
 * every connection from one pid as that process: it cleans the process up
 * only when the last of them closes, so a request still queued on one is
 * served before the cleanup, as on a single connection.
 *
 * A connection opened after the daemon restarted reaches the new daemon,
 * while the process may not have restored yet; a request on it would wait out
 * the grace period that is waiting for this very process. Before using a
 * further connection the client compares its GET_INSTANCE answer with the one
 * its first connection gave, and treats a mismatch as a broken connection.
 * -------------------------------------------------------------------------- */

/* --------------------------------------------------------------------------
 * Handler priority
 *
 * Each connection is served by a daemon thread of its own, which runs at the
 * daemon's launch priority. A per-thread connection (AGNOCAST_DAEMON_CONN_PER_THREAD)
 * names its thread with BIND_THREAD right after GET_INSTANCE; a daemon started
 * with AGNOCAST_DAEMON_FOLLOW_CLIENT_PRIO=1 then runs that connection's handler
 * at the thread's policy and priority, so a request is served at the priority
 * of the thread that waits for it. The daemon reads the priority from the
 * kernel (the tid must be a thread of the connecting pid), so a client cannot
 * claim one its thread does not have, and caps it at the daemon's launch
 * priority. It is read once: a thread that changes its priority later keeps
 * the old one for its handler until it reconnects. Other connections, and
 * every connection of a daemon without the variable, keep the launch priority.
 *
 * While a handler holds any of the daemon's locks it runs at the launch
 * priority (a priority ceiling, ceiling_mutex.hpp), so a task between the two
 * priorities cannot preempt it there, and a high-priority handler waits for a
 * low-priority one at most for that one's critical section. The work outside
 * the locks, including the wait to start, runs at the client's priority.
 * -------------------------------------------------------------------------- */

/* ---- AGNOCAST_CMD_BIND_THREAD (73) ---- */
/* Served during the grace period. A daemon without the command answers EINVAL,
 * which the client ignores. */
struct BindThreadRequest
{
  int32_t tid; /* the calling thread, as gettid() gives it */
};
struct BindThreadResponse
{
  uint32_t applied; /* 1 when the handler now runs at the values below */
  int32_t policy;   /* SCHED_* the handler runs at */
  int32_t priority; /* sched_priority (0 for non-real-time policies) */
  int32_t nice;     /* nice value (non-real-time policies) */
};

/* ---- AGNOCAST_CMD_GET_INSTANCE (72) ---- */
/* Request: no payload. Served during the grace period. */
struct GetInstanceResponse
{
  uint64_t instance; /* nonzero, differs between daemon runs */
};

/* ---- AGNOCAST_CMD_GET_RECOVERY_STATUS (71) ---- */
struct GetRecoveryStatusResponse
{
  uint32_t recovering;         /* 1 during the grace period */
  uint32_t expected_num;       /* live clients found in the state file */
  uint32_t restored_num;       /* of those, restored */
  uint32_t dead_num;           /* of those, found dead (before or during) */
  uint32_t fenced_num;         /* of those, killed for not restoring in time */
  uint32_t claim_num;          /* references subscribers reported */
  uint32_t rejected_claim_num; /* references to an entry a live publisher did not report */
  uint32_t orphan_claim_num;   /* references to an entry of a publisher that died */
  uint32_t dedup_publish_num;  /* repeated publishes answered from an existing entry */
  uint32_t recovery_num;       /* recoveries this daemon ran (0 or 1) */
  int64_t grace_ns;            /* how long the grace period lasted */
  int64_t load_ns;             /* loading persisted metadata (A, B; 0 for C) */
};

/* --------------------------------------------------------------------------
 * Compile-time layout assertions
 *
 * Verify sizes for the framing headers and shared types.  Payload structs that
 * contain explicit _pad fields are also asserted to confirm the intended size.
 * -------------------------------------------------------------------------- */
#ifdef __cplusplus
static_assert(sizeof(struct RequestHeader) == 8, "RequestHeader must be 8 bytes");
static_assert(sizeof(struct ResponseHeader) == 8, "ResponseHeader must be 8 bytes");
static_assert(sizeof(struct BenchTimingTrailer) == 48, "BenchTimingTrailer must be 48 bytes");
static_assert(
  sizeof(struct AgnocastPublisherShmInfo) == 24, "AgnocastPublisherShmInfo must be 24 bytes");
static_assert(
  sizeof(struct AgnocastExitSubscriptionInfo) == 260,
  "AgnocastExitSubscriptionInfo must be 260 bytes");
static_assert(
  sizeof(struct AgnocastTopicInfoEntry) == 264, "AgnocastTopicInfoEntry must be 264 bytes");
static_assert(sizeof(struct AddProcessRequest) == 8, "AddProcessRequest must be 8 bytes");
static_assert(sizeof(struct AddProcessResponse) == 24, "AddProcessResponse must be 24 bytes");
static_assert(
  sizeof(struct AddSubscriberResponse) == 272, "AddSubscriberResponse must be 272 bytes");
static_assert(sizeof(struct AddPublisherResponse) == 260, "AddPublisherResponse must be 260 bytes");
static_assert(sizeof(struct ReleaseSubRefRequest) == 272, "ReleaseSubRefRequest must be 272 bytes");
static_assert(sizeof(struct PublishMsgRequest) == 272, "PublishMsgRequest must be 272 bytes");
static_assert(sizeof(struct ReceiveMsgResponse) == 24792, "ReceiveMsgResponse must be 24792 bytes");
static_assert(sizeof(struct TakeMsgResponse) == 24600, "TakeMsgResponse must be 24600 bytes");
static_assert(
  sizeof(struct GetSubscriberNumResponse) == 16, "GetSubscriberNumResponse must be 16 bytes");
static_assert(
  sizeof(struct GetSubscriberQosResponse) == 8, "GetSubscriberQosResponse must be 8 bytes");
static_assert(
  sizeof(struct GetPublisherQosResponse) == 8, "GetPublisherQosResponse must be 8 bytes");
static_assert(sizeof(struct AddBridgeResponse) == 8, "AddBridgeResponse must be 8 bytes");
static_assert(
  sizeof(struct CheckAndRequestBridgeShutdownResponse) == 4,
  "CheckAndRequestBridgeShutdownResponse must be 4 bytes");
static_assert(sizeof(struct RestoreProcessRequest) == 16, "RestoreProcessRequest must be 16 bytes");
static_assert(
  sizeof(struct RestoreMappingsRequest) == 264, "RestoreMappingsRequest must be 264 bytes");
static_assert(
  sizeof(struct RestorePublisherRequest) == 536, "RestorePublisherRequest must be 536 bytes");
static_assert(
  sizeof(struct RestoreSubscriberRequest) == 536, "RestoreSubscriberRequest must be 536 bytes");
static_assert(
  sizeof(struct RestoreEntriesRequest) == 528, "RestoreEntriesRequest must be 528 bytes");
static_assert(sizeof(struct GetInstanceResponse) == 8, "GetInstanceResponse must be 8 bytes");
static_assert(sizeof(struct BindThreadRequest) == 4, "BindThreadRequest must be 4 bytes");
static_assert(sizeof(struct BindThreadResponse) == 16, "BindThreadResponse must be 16 bytes");
static_assert(
  sizeof(struct GetRecoveryStatusResponse) == 56, "GetRecoveryStatusResponse must be 56 bytes");
#else
_Static_assert(sizeof(struct RequestHeader) == 8, "RequestHeader must be 8 bytes");
_Static_assert(sizeof(struct ResponseHeader) == 8, "ResponseHeader must be 8 bytes");
_Static_assert(sizeof(struct BenchTimingTrailer) == 48, "BenchTimingTrailer must be 48 bytes");
_Static_assert(
  sizeof(struct AgnocastPublisherShmInfo) == 24, "AgnocastPublisherShmInfo must be 24 bytes");
_Static_assert(
  sizeof(struct AgnocastExitSubscriptionInfo) == 260,
  "AgnocastExitSubscriptionInfo must be 260 bytes");
_Static_assert(
  sizeof(struct AgnocastTopicInfoEntry) == 264, "AgnocastTopicInfoEntry must be 264 bytes");
_Static_assert(sizeof(struct AddProcessRequest) == 8, "AddProcessRequest must be 8 bytes");
_Static_assert(sizeof(struct AddProcessResponse) == 24, "AddProcessResponse must be 24 bytes");
_Static_assert(
  sizeof(struct AddSubscriberResponse) == 272, "AddSubscriberResponse must be 272 bytes");
_Static_assert(
  sizeof(struct AddPublisherResponse) == 260, "AddPublisherResponse must be 260 bytes");
_Static_assert(
  sizeof(struct ReleaseSubRefRequest) == 272, "ReleaseSubRefRequest must be 272 bytes");
_Static_assert(sizeof(struct PublishMsgRequest) == 272, "PublishMsgRequest must be 272 bytes");
_Static_assert(
  sizeof(struct ReceiveMsgResponse) == 24792, "ReceiveMsgResponse must be 24792 bytes");
_Static_assert(sizeof(struct TakeMsgResponse) == 24600, "TakeMsgResponse must be 24600 bytes");
_Static_assert(
  sizeof(struct GetSubscriberNumResponse) == 16, "GetSubscriberNumResponse must be 16 bytes");
_Static_assert(
  sizeof(struct GetSubscriberQosResponse) == 8, "GetSubscriberQosResponse must be 8 bytes");
_Static_assert(
  sizeof(struct GetPublisherQosResponse) == 8, "GetPublisherQosResponse must be 8 bytes");
_Static_assert(sizeof(struct AddBridgeResponse) == 8, "AddBridgeResponse must be 8 bytes");
_Static_assert(
  sizeof(struct CheckAndRequestBridgeShutdownResponse) == 4,
  "CheckAndRequestBridgeShutdownResponse must be 4 bytes");
#endif
