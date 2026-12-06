#include "mq/raft/raft_transport.h"

#include <cstdio>
#include <utility>

namespace {

SendResult map_status(PeerSender::SendStatus s) {
    switch (s) {
      case PeerSender::SendStatus::Ok:     return SendResult::Ok;
      case PeerSender::SendStatus::Full:   return SendResult::Full;
      case PeerSender::SendStatus::Closed: return SendResult::Closed;
    }
    return SendResult::Closed;
}

}  // namespace

DirectTransport::DirectTransport(
    uint32_t me, uint32_t nodes,
    const std::vector<peerSenderconfig>& peers,
    std::string bind_ip)
    : me_(me), nodes_(nodes), bind_ip_(std::move(bind_ip)) {
    for (const auto& p : peers) {
        if (p.id == 0 || p.id == me_ || p.id > nodes_) continue;
        peers_[p.id] = std::make_unique<PeerSender>(
            me_, p.ip, p.port, bind_ip_);
    }
}

bool DirectTransport::start() {
    for (auto& kv : peers_) {
        if (!kv.second->start()) {
            stop();
            return false;
        }
    }
    return true;
}

void DirectTransport::stop() {
    for (auto& kv : peers_) {
        if (kv.second) kv.second->stop();
    }
}

SendResult DirectTransport::send(uint32_t to, const rcp& msg) {
    if (to == me_) return SendResult::Ok;
    if (to == 0 || to > nodes_) return SendResult::BadTarget;
    auto it = peers_.find(to);
    if (it == peers_.end() || !it->second) return SendResult::BadTarget;
    return map_status(it->second->try_send_status(to, msg));
}

std::string DirectTransport::status_json() {
    std::string out;
    out.reserve(256);
    out += "{\"mode\":\"direct\",\"peers\":[";
    bool first = true;
    for (auto& kv : peers_) {
        if (!kv.second) continue;
        if (!first) out += ',';
        first = false;
        out += "{\"id\":";
        out += std::to_string(kv.first);
        out += ",\"connected\":";
        out += kv.second->connected() ? "true" : "false";
        out += ",\"queue\":";
        out += std::to_string(kv.second->queue_depth());
        out += ",\"send_full\":";
        out += std::to_string(kv.second->send_full());
        out += '}';
    }
    out += "]}";
    return out;
}

RouterTransport::RouterTransport(uint32_t me, std::string router_ip,
                                 uint16_t router_port, uint32_t nodes,
                                 std::string bind_ip)
    : me_(me), nodes_(nodes), bind_ip_(std::move(bind_ip)),
      router_(std::make_unique<PeerSender>(me, std::move(router_ip),
                                           router_port, bind_ip_)) {}

bool RouterTransport::start() {
    return router_ && router_->start();
}

void RouterTransport::stop() {
    if (router_) router_->stop();
}

SendResult RouterTransport::send(uint32_t to, const rcp& msg) {
    if (to == 0 || to == me_ || to > nodes_) return SendResult::BadTarget;
    if (!router_) return SendResult::Closed;
    return map_status(router_->try_send_status(to, msg));
}

std::string RouterTransport::status_json() {
    std::string out;
    out.reserve(128);
    out += "{\"mode\":\"router\",\"connected\":";
    out += (router_ && router_->connected()) ? "true" : "false";
    out += ",\"queue\":";
    if (router_) out += std::to_string(router_->queue_depth());
    else        out += "0";
    out += ",\"send_full\":";
    if (router_) out += std::to_string(router_->send_full());
    else        out += "0";
    out += '}';
    return out;
}
