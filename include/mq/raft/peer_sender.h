#ifndef MQ_RAFT_PEER_SENDER_H
#define MQ_RAFT_PEER_SENDER_H
#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <mutex>
#include <string>
#include <thread>
#include "mq/raft/raft_message.h"
class PeerSender {
 public:
  enum class SendStatus { Ok, Full, Closed };

  PeerSender(uint32_t self_id, std::string peer_ip, uint16_t peer_port,
             std::string local_ip = "");
  ~PeerSender();
  PeerSender(const PeerSender&) = delete;
  PeerSender& operator=(const PeerSender&) = delete;
  bool start();
  bool try_send(uint32_t to,const rcp& msg);
  SendStatus try_send_status(uint32_t to, const rcp& msg);
  void stop();
  bool send_raw(const std::string& m);

  bool connected();
  std::size_t queue_depth();
  uint64_t send_full() const {
    return send_full_.load(std::memory_order_relaxed);
  }
 private:
  void workloop();
  bool connect_peer();
  void close_fd();
  enum class SendResult { Ok, Timeout, Closed };
  enum class AckResult { Ok, Timeout, Closed };
  SendResult send_all(const std::string& frame);
  AckResult read_ack();
  bool wait_backoff(std::size_t ms);
  bool stopping_requested();
  static constexpr std::size_t kMaxTasks = 128;
  static constexpr std::size_t kMaxBytes = 16u * 1024u * 1024u;
  static constexpr std::size_t kBackoffStartMs = 100;
  static constexpr std::size_t kBackoffMaxMs = 500;
  static constexpr int kIOTimeoutMs = 2000;
  static constexpr int kConnectSliceMs = 50;
  uint32_t self_id_;
  std::string peer_ip_;
  uint16_t peer_port_;
  std::string local_ip_;
  unsigned char peer_addr_[4] = {0, 0, 0, 0};
  std::mutex mtx_;
  std::condition_variable cv_;
  std::deque<std::string> queue_;
  std::size_t queued_bytes_ = 0;
  bool stopping_ = false;
  bool started_ = false;
  std::mutex fd_mtx_;
  int fd_ = -1;
  std::atomic<uint64_t> send_full_{0};
  std::thread worker_;
};

#endif  
