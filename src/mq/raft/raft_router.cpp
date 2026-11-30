#include "mq/raft/raft_router.h"
#include <algorithm>
#include <chrono>

static bool read_be32(const unsigned char* p, uint32_t& v) {
  v = (static_cast<uint32_t>(p[0]) << 24) |
      (static_cast<uint32_t>(p[1]) << 16) |
      (static_cast<uint32_t>(p[2]) << 8) |
      static_cast<uint32_t>(p[3]);
  return true;
}

Raft_router::Raft_router(
    std::unordered_map<uint32_t, std::pair<std::string, uint32_t>> map_,
    int port)
    : map(std::move(map_)) {
  (void)port;
}

Raft_router::~Raft_router() { stop(); }

void Raft_router::stop() {
    if (stopping.exchange(true)) return;
    q_cv_.notify_all();
    if (delay_thread_.joinable()) delay_thread_.join();

    std::lock_guard<std::mutex> lk(q_mu_);
    std::priority_queue<Delayed, std::vector<Delayed>, DelayedCmp> empty;
    delay_q_.swap(empty);
}

void Raft_router::handle_control(const std::string& p) {
    uint8_t op = p[8];
    if (op == 0xF0 && p.size() >= 17) {
        uint32_t drop = read_u32_be(
            reinterpret_cast<const unsigned char*>(p.c_str() + 9));
        uint32_t delay = read_u32_be(
            reinterpret_cast<const unsigned char*>(p.c_str() + 13));
        drop_permille.store(std::min(drop, 1000u));
        delay_ms.store(std::min(delay, 1000u));
    } else if (op == 0xF1 && p.size() >= 13) {
        uint32_t id = read_u32_be(
            reinterpret_cast<const unsigned char*>(p.c_str() + 9));
        if (id >= 1 && id < 64) disabled |= (1ull << id);
    } else if (op == 0xF2 && p.size() >= 13) {
        uint32_t id = read_u32_be(
            reinterpret_cast<const unsigned char*>(p.c_str() + 9));
        if (id >= 1 && id < 64) disabled &= ~(1ull << id);
    } else if (op == 0xF3) {
        drop_permille = 0;
        delay_ms = 0;
        disabled = 0;
        {
            std::lock_guard<std::mutex> lk(q_mu_);
            std::priority_queue<Delayed, std::vector<Delayed>, DelayedCmp> empty;
            delay_q_.swap(empty);
        }
        q_cv_.notify_all();
    }
}

bool Raft_router::enqueue_delayed(uint32_t to, uint32_t from,
                                  const std::string& payload,
                                  uint32_t delay_ms) {
    thread_local std::mt19937 rng{std::random_device{}()};
    std::uniform_int_distribution<uint32_t> jitter(0, delay_ms);

    auto due = std::chrono::steady_clock::now() +
               std::chrono::milliseconds(jitter(rng));

    std::lock_guard<std::mutex> lk(q_mu_);
    if (stopping.load()) return false;
    if (delay_q_.size() >= kMaxDelayed) return false;

    delay_q_.push(Delayed{due, delay_seq_.fetch_add(1), to, from, payload});
    q_cv_.notify_one();
    return true;
}

void Raft_router::deliver(const Delayed& item) {
    uint64_t bit = (1ull << item.to) | (1ull << item.from);
    if (disabled.load() & bit) return;

    auto it = out.find(item.to);
    if (it != out.end()) {
        it->second->send_raw(item.payload);
    }
}

void Raft_router::delay_loop() {
    std::unique_lock<std::mutex> lk(q_mu_);

    while (!stopping.load()) {
        if (delay_q_.empty()) {
            q_cv_.wait(lk, [this] {
                return stopping.load() || !delay_q_.empty();
            });
            continue;
        }

        auto due = delay_q_.top().due;
        if (std::chrono::steady_clock::now() < due) {
            q_cv_.wait_until(lk, due);
            continue;
        }

        Delayed item = delay_q_.top();
        delay_q_.pop();

        lk.unlock();
        deliver(item);
        lk.lock();
    }
}

bool Raft_router::start(int port) {
    epoll_.set_handler([this](const std::string payload) -> std::string {
        if (payload.size() < 9) return {};

        uint32_t to = 0;
        uint32_t from = 0;
        read_be32(reinterpret_cast<const unsigned char*>(payload.c_str()), to);
        read_be32(reinterpret_cast<const unsigned char*>(payload.c_str() + 4),
                  from);

        // 1. 控制帧
        if (to == 0) {
            handle_control(payload);
            return {};
        }

        // 2. 非法 id
        if (to >= 64 || from >= 64) return {};

        // 3. 双向断连
        uint64_t bit = (1ull << to) | (1ull << from);
        if ((disabled.load() & bit) != 0) return {};

        // 4. 概率丢包
        thread_local std::mt19937 rng{std::random_device{}()};
        thread_local std::uniform_int_distribution<uint32_t> dist(0, 999);
        uint32_t drop = drop_permille.load();
        if (drop != 0 && dist(rng) < drop) return {};

        // 5. 转发 / 延迟
        auto it = out.find(to);
        if (it == out.end()) return {};

        uint32_t delay = delay_ms.load();
        if (delay == 0) {
            it->second->send_raw(std::move(payload));
        } else {
            enqueue_delayed(to, from, payload, delay);
        }
        return {};
    });

    for (auto& p : map) {
        std::unique_ptr<PeerSender> m =
            std::make_unique<PeerSender>(0, p.second.first, p.second.second);
        if (!m->start()) return false;
        out.emplace(p.first, std::move(m));
    }

    try {
        delay_thread_ = std::thread(&Raft_router::delay_loop, this);
    } catch (...) {
        return false;
    }

    epoll_.start(port);
    return true;
}
