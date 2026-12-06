#ifndef RAFT_ROUTER_H
#define RAFT_ROUTER_H
#include "Epoll.h"
#include "mq/io/File_io.h"
#include "mq/raft/peer_sender.h"
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <queue>
#include <random>
#include <string>
#include <string_view>
#include <thread>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <vector>

struct Delayed {
    std::chrono::steady_clock::time_point due;
    uint64_t seq;
    uint32_t to;
    uint32_t from;
    std::string payload;
};

struct DelayedCmp {
    bool operator()(const Delayed& a, const Delayed& b) const {
        return std::tie(a.due, a.seq) > std::tie(b.due, b.seq);
    }
};

struct LinkImpair {
    uint32_t drop_permille = 0;
    uint32_t delay_ms = 0;
};

struct RouterStats {
    std::atomic<uint64_t> received{0};
    std::atomic<uint64_t> forwarded{0};       // 交给目标 PeerSender 的帧
    std::atomic<uint64_t> delayed{0};         // 进入延迟队列的帧
    std::atomic<uint64_t> queue_full{0};      // 延迟队列满，直接丢
    std::atomic<uint64_t> disabled{0};        // 节点被断连
    std::atomic<uint64_t> no_target{0};       // out 里找不到目标
    std::atomic<uint64_t> drop_random{0};     // 概率丢包（全局或按链路）
    std::atomic<uint64_t> peer_queue_full{0}; // 目标 PeerSender 队列满
    std::atomic<uint64_t> bad_control{0};     // 非法控制帧 / 非法帧头
};

class Raft_router {
    public:
    Raft_router(std::unordered_map<uint32_t, std::pair<std::string, uint32_t>> map,
                int port);
    ~Raft_router();
    Epoll epoll_;
    bool start(int port);
    std::string stats_json() const;
    void stop();

    // 控制帧 opcode。0xF0~0xF3 保持原有语义；0xF4 统计；0xF5 按链路注入；
    // 0xF6 清零统计并重播种 RNG。
    static constexpr uint8_t kOpStats = 0xF4;
    static constexpr uint8_t kOpLinkImpair = 0xF5;
    static constexpr uint8_t kOpResetStats = 0xF6;

    private:
    struct Control {
        uint8_t op = 0;
        uint32_t id = 0;
        uint32_t from = 0;
        uint32_t to = 0;
        uint32_t drop = 0;
        uint32_t delay = 0;
    };

    static bool parse_control(std::string_view p, Control& c);
    std::string handle_control(std::string_view p);
    void apply_control(const Control& c);
    LinkImpair effective_impair(uint32_t from, uint32_t to) const;
    uint32_t next_rand(uint32_t max_exclusive);
    void mix_decision(uint32_t from, uint32_t to, uint32_t drop,
                      uint32_t delay, uint32_t r);
    void reset_stats();
    bool enqueue_delayed(uint32_t to, uint32_t from,
                         const std::string& payload, uint32_t delay_ms);
    void delay_loop();
    void deliver(const Delayed& item);

    int port_ = 0;
    uint64_t seed_ = 1;
    std::mt19937 rng_;
    std::mutex rng_mu_;
    mutable std::mutex hash_mu_;
    uint64_t decision_hash_ = 1469598103934665603ull;
    std::atomic<bool> stopping_{false};

    std::unordered_map<uint32_t, std::pair<std::string, uint32_t>> map;
    std::unordered_map<uint32_t, std::unique_ptr<PeerSender>> out;

    std::atomic<uint32_t> drop_permille{0};
    std::atomic<uint32_t> delay_ms{0};
    std::atomic<uint64_t> disabled{0};

    RouterStats stat;
    std::array<std::array<LinkImpair, 64>, 64> link_{};
    mutable std::mutex link_mu_;

    // 旧的 rpc/bytes/by_to 统计保留，cluster.py 的 begin/end 还在用。
    std::atomic<uint64_t> rpc_total{0};
    std::atomic<uint64_t> bytes_total{0};
    std::array<std::atomic<uint64_t>, 64> rpc_by_to{};

    std::size_t max_delayed_ = 8192;
    std::atomic<uint64_t> delay_depth_{0};
    std::priority_queue<Delayed, std::vector<Delayed>, DelayedCmp> delay_q_;
    std::mutex q_mu_;
    std::condition_variable q_cv_;
    std::thread delay_thread_;
    std::atomic<uint64_t> delay_seq_{0};
};
#endif
