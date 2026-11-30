#ifndef RAFT_ROUTER_H
#define RAFT_ROUTER_H
#include "Epoll.h"
#include "mq/io/File_io.h"
#include "mq/raft/peer_sender.h"
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <queue>
#include <random>
#include <string>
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

class Raft_router {
    public:
    Raft_router(std::unordered_map<uint32_t, std::pair<std::string, uint32_t>> map,
                int port);
    ~Raft_router();
    Epoll epoll_;
    bool start(int port);
    void handle_control(const std::string& p);
    void stop();

    private:
    static constexpr std::size_t kMaxDelayed = 8192;

    bool enqueue_delayed(uint32_t to, uint32_t from,
                         const std::string& payload, uint32_t delay_ms);
    void delay_loop();
    void deliver(const Delayed& item);

    int port=0;
    std::atomic<bool> stopping{false};
    std::unordered_map<uint32_t, std::pair<std::string, uint32_t>> map;
    std::unordered_map<uint32_t, std::unique_ptr<PeerSender>> out;
    std::atomic<uint32_t> drop_permille{0};
    std::atomic<uint32_t> delay_ms{0};
    std::atomic<uint64_t> disabled{0};

    std::priority_queue<Delayed, std::vector<Delayed>, DelayedCmp> delay_q_;
    std::mutex q_mu_;
    std::condition_variable q_cv_;
    std::thread delay_thread_;
    std::atomic<uint64_t> delay_seq_{0};
};
#endif
