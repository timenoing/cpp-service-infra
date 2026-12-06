#include "mq/raft/raft_router.h"
#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>

static uint64_t getenv_u64(const char* name, uint64_t def) {
  const char* v = std::getenv(name);
  if (v == nullptr || *v == '\0') return def;
  char* end = nullptr;
  unsigned long long x = std::strtoull(v, &end, 10);
  return (end == v) ? def : static_cast<uint64_t>(x);
}

static bool read_be32(const unsigned char* p, uint32_t& v) {
  v = (static_cast<uint32_t>(p[0]) << 24) |
      (static_cast<uint32_t>(p[1]) << 16) |
      (static_cast<uint32_t>(p[2]) << 8) |
      static_cast<uint32_t>(p[3]);
  return true;
}

static uint32_t be32_at(std::string_view p, std::size_t off) {
  uint32_t v = 0;
  read_be32(reinterpret_cast<const unsigned char*>(p.data() + off), v);
  return v;
}

Raft_router::Raft_router(
    std::unordered_map<uint32_t, std::pair<std::string, uint32_t>> map_,
    int port)
    : port_(port), map(std::move(map_)) {
  seed_ = getenv_u64("RAFT_ROUTER_SEED", 1);
  rng_.seed(static_cast<uint32_t>(seed_));
  max_delayed_ = static_cast<std::size_t>(
      getenv_u64("RAFT_ROUTER_MAX_DELAYED", 8192));
  if (max_delayed_ == 0) max_delayed_ = 1;
  std::fprintf(stderr, "router seed=%llu max_delayed=%zu\n",
               (unsigned long long)seed_, max_delayed_);
}

Raft_router::~Raft_router() { stop(); }

uint32_t Raft_router::next_rand(uint32_t max_exclusive) {
    if (max_exclusive == 0) return 0;
    std::lock_guard<std::mutex> lk(rng_mu_);
    std::uniform_int_distribution<uint32_t> d(0, max_exclusive - 1);
    return d(rng_);
}

void Raft_router::mix_decision(uint32_t from, uint32_t to, uint32_t drop,
                               uint32_t delay, uint32_t r) {
    std::lock_guard<std::mutex> lk(hash_mu_);
    uint64_t h = decision_hash_;
    h ^= (static_cast<uint64_t>(from) << 32) | to;
    h *= 1099511628211ull;
    h ^= (static_cast<uint64_t>(drop) << 32) | delay;
    h *= 1099511628211ull;
    h ^= r;
    h *= 1099511628211ull;
    decision_hash_ = h;
}

void Raft_router::reset_stats() {
    stat.received = 0;
    stat.forwarded = 0;
    stat.delayed = 0;
    stat.queue_full = 0;
    stat.disabled = 0;
    stat.no_target = 0;
    stat.drop_random = 0;
    stat.peer_queue_full = 0;
    stat.bad_control = 0;
    rpc_total = 0;
    bytes_total = 0;
    for (auto& n : rpc_by_to) n = 0;
    {
        std::lock_guard<std::mutex> lk(hash_mu_);
        decision_hash_ = 1469598103934665603ull;
    }
    {
        std::lock_guard<std::mutex> lk(rng_mu_);
        rng_.seed(static_cast<uint32_t>(seed_));
    }
}

std::string Raft_router::stats_json() const {
    std::string out;
    out.reserve(768);
    out += "{\"seed\":";
    out += std::to_string(seed_);
    out += ",\"rpc\":";
    out += std::to_string(rpc_total.load(std::memory_order_relaxed));
    out += ",\"bytes\":";
    out += std::to_string(bytes_total.load(std::memory_order_relaxed));
    out += ",\"by_to\":[";
    for (std::size_t i = 0; i < rpc_by_to.size(); ++i) {
        if (i != 0) out += ',';
        out += std::to_string(
            rpc_by_to[i].load(std::memory_order_relaxed));
    }
    out += "],\"received\":";
    out += std::to_string(stat.received.load(std::memory_order_relaxed));
    out += ",\"forwarded\":";
    out += std::to_string(stat.forwarded.load(std::memory_order_relaxed));
    out += ",\"delayed\":";
    out += std::to_string(stat.delayed.load(std::memory_order_relaxed));
    out += ",\"queue_full\":";
    out += std::to_string(stat.queue_full.load(std::memory_order_relaxed));
    out += ",\"disabled\":";
    out += std::to_string(stat.disabled.load(std::memory_order_relaxed));
    out += ",\"no_target\":";
    out += std::to_string(stat.no_target.load(std::memory_order_relaxed));
    out += ",\"drop_random\":";
    out += std::to_string(stat.drop_random.load(std::memory_order_relaxed));
    out += ",\"peer_queue_full\":";
    out += std::to_string(stat.peer_queue_full.load(std::memory_order_relaxed));
    out += ",\"bad_control\":";
    out += std::to_string(stat.bad_control.load(std::memory_order_relaxed));
    uint64_t hash = 0;
    {
        std::lock_guard<std::mutex> lk(hash_mu_);
        hash = decision_hash_;
    }
    out += ",\"decision_hash\":";
    out += std::to_string(hash);
    out += ",\"delay_queue_depth\":";
    out += std::to_string(delay_depth_.load(std::memory_order_relaxed));
    out += ",\"max_delayed\":";
    out += std::to_string(max_delayed_);
    out += '}';
    return out;
}

bool Raft_router::parse_control(std::string_view p, Control& c) {
    if (p.size() < 9) return false;
    if (be32_at(p, 0) != 0) return false;
    c.op = static_cast<uint8_t>(p[8]);
    switch (c.op) {
      case 0xF0:
        if (p.size() != 17) return false;
        c.drop = be32_at(p, 9);
        c.delay = be32_at(p, 13);
        return c.drop <= 1000 && c.delay <= 10000;
      case 0xF1:
      case 0xF2:
        if (p.size() != 13) return false;
        c.id = be32_at(p, 9);
        return c.id >= 1 && c.id < 64;
      case 0xF3:
        return p.size() == 9;
      case 0xF4:
        return p.size() == 9;
      case 0xF5:
        if (p.size() != 25) return false;
        c.from = be32_at(p, 9);
        c.to = be32_at(p, 13);
        c.drop = be32_at(p, 17);
        c.delay = be32_at(p, 21);
        if (c.from < 1 || c.from >= 64 || c.to < 1 || c.to >= 64) {
            return false;
        }
        return c.drop <= 1000 && c.delay <= 10000;
      case 0xF6:
        return p.size() == 9;
      default:
        return false;
    }
}

LinkImpair Raft_router::effective_impair(uint32_t from, uint32_t to) const {
    LinkImpair e;
    {
        std::lock_guard<std::mutex> lk(link_mu_);
        e = link_[from][to];
    }
    if (e.drop_permille == 0) e.drop_permille = drop_permille.load();
    if (e.delay_ms == 0) e.delay_ms = delay_ms.load();
    return e;
}

void Raft_router::apply_control(const Control& c) {
    switch (c.op) {
      case 0xF0:
        drop_permille.store(std::min(c.drop, 1000u));
        delay_ms.store(std::min(c.delay, 10000u));
        break;
      case 0xF1:
        disabled |= (1ull << c.id);
        break;
      case 0xF2:
        disabled &= ~(1ull << c.id);
        break;
      case 0xF3: {
        drop_permille = 0;
        delay_ms = 0;
        disabled = 0;
        {
            std::lock_guard<std::mutex> lk(link_mu_);
            for (auto& row : link_) {
                for (auto& e : row) e = LinkImpair{};
            }
        }
        {
            std::lock_guard<std::mutex> lk(q_mu_);
            std::priority_queue<Delayed, std::vector<Delayed>, DelayedCmp> empty;
            delay_q_.swap(empty);
            delay_depth_ = 0;
        }
        q_cv_.notify_all();
        break;
      }
      case 0xF5: {
        std::lock_guard<std::mutex> lk(link_mu_);
        link_[c.from][c.to].drop_permille = std::min(c.drop, 1000u);
        link_[c.from][c.to].delay_ms = std::min(c.delay, 10000u);
        break;
      }
      case 0xF6:
        reset_stats();
        break;
      default:
        break;
    }
}

std::string Raft_router::handle_control(std::string_view p) {
    Control c;
    if (!parse_control(p, c)) {
        stat.bad_control.fetch_add(1, std::memory_order_relaxed);
        return {};
    }
    apply_control(c);
    if (c.op == kOpStats) return stats_json();
    return {};
}

bool Raft_router::enqueue_delayed(uint32_t to, uint32_t from,
                                  const std::string& payload,
                                  uint32_t delay_ms) {
    uint32_t jitter = delay_ms == 0 ? 0 : next_rand(delay_ms + 1);
    mix_decision(from, to, 0, delay_ms, jitter);

    auto due = std::chrono::steady_clock::now() +
               std::chrono::milliseconds(jitter);

    {
        std::lock_guard<std::mutex> lk(q_mu_);
        if (stopping_.load()) return false;
        if (delay_q_.size() >= max_delayed_) {
            stat.queue_full.fetch_add(1, std::memory_order_relaxed);
            return false;
        }
        delay_q_.push(Delayed{due, delay_seq_.fetch_add(1), to, from, payload});
        delay_depth_.fetch_add(1, std::memory_order_relaxed);
    }
    q_cv_.notify_one();
    return true;
}

void Raft_router::deliver(const Delayed& item) {
    uint64_t bit = (1ull << item.to) | (1ull << item.from);
    if ((disabled.load() & bit) != 0) {
        stat.disabled.fetch_add(1, std::memory_order_relaxed);
        return;
    }

    auto it = out.find(item.to);
    if (it == out.end()) {
        stat.no_target.fetch_add(1, std::memory_order_relaxed);
        return;
    }
    if (it->second->send_raw(item.payload)) {
        stat.forwarded.fetch_add(1, std::memory_order_relaxed);
    } else {
        stat.peer_queue_full.fetch_add(1, std::memory_order_relaxed);
    }
}

void Raft_router::delay_loop() {
    std::unique_lock<std::mutex> lk(q_mu_);

    while (!stopping_.load()) {
        if (delay_q_.empty()) {
            q_cv_.wait(lk, [this] {
                return stopping_.load() || !delay_q_.empty();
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
        delay_depth_.fetch_sub(1, std::memory_order_relaxed);

        lk.unlock();
        deliver(item);
        lk.lock();
    }
}

bool Raft_router::start(int port) {
    epoll_.set_handler([this](const std::string payload) -> std::string {
        if (payload.size() < 9) {
            stat.bad_control.fetch_add(1, std::memory_order_relaxed);
            return {};
        }
        uint32_t to = 0;
        uint32_t from = 0;
        read_be32(reinterpret_cast<const unsigned char*>(payload.c_str()), to);
        read_be32(reinterpret_cast<const unsigned char*>(payload.c_str() + 4),
                  from);

        if (to == 0) {
            return handle_control(payload);
        }
        if (to >= 64 || from >= 64 || from == 0) {
            stat.bad_control.fetch_add(1, std::memory_order_relaxed);
            return {};
        }

        stat.received.fetch_add(1, std::memory_order_relaxed);
        uint64_t bit = (1ull << to) | (1ull << from);
        if ((disabled.load() & bit) != 0) {
            stat.disabled.fetch_add(1, std::memory_order_relaxed);
            return {};
        }

        LinkImpair eff = effective_impair(from, to);
        if (eff.drop_permille != 0) {
            uint32_t r = next_rand(1000);
            mix_decision(from, to, eff.drop_permille, eff.delay_ms, r);
            if (r < eff.drop_permille) {
                stat.drop_random.fetch_add(1, std::memory_order_relaxed);
                return {};
            }
        }

        rpc_total.fetch_add(1, std::memory_order_relaxed);
        bytes_total.fetch_add(payload.size(), std::memory_order_relaxed);
        rpc_by_to[to].fetch_add(1, std::memory_order_relaxed);

        auto it = out.find(to);
        if (it == out.end()) {
            stat.no_target.fetch_add(1, std::memory_order_relaxed);
            return {};
        }

        if (eff.delay_ms == 0) {
            if (it->second->send_raw(payload)) {
                stat.forwarded.fetch_add(1, std::memory_order_relaxed);
            } else {
                stat.peer_queue_full.fetch_add(1, std::memory_order_relaxed);
            }
        } else {
            if (enqueue_delayed(to, from, payload, eff.delay_ms)) {
                stat.delayed.fetch_add(1, std::memory_order_relaxed);
            }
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

void Raft_router::stop() {
    if (stopping_.exchange(true)) return;
    q_cv_.notify_all();
    if (delay_thread_.joinable()) delay_thread_.join();

    std::lock_guard<std::mutex> lk(q_mu_);
    std::priority_queue<Delayed, std::vector<Delayed>, DelayedCmp> empty;
    delay_q_.swap(empty);
    delay_depth_ = 0;
}
