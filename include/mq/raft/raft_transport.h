#ifndef MQ_RAFT_RAFT_TRANSPORT_H
#define MQ_RAFT_RAFT_TRANSPORT_H

#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "mq/raft/peer_sender.h"

struct peerSenderconfig {
    uint32_t id = 0;
    uint16_t port = 0;
    std::string ip;
};

enum class TransportMode {
    Direct = 0,
    Router = 1,
};

enum class SendResult {
    Ok = 0,
    Full = 1,
    Closed = 2,
    BadTarget = 3,
};

// 只抽象出站发送：入站仍由 raftnode 的 Epoll handler 处理。
class RaftTransport {
    public:
    virtual ~RaftTransport() = default;
    virtual bool start() = 0;
    virtual void stop() = 0;
    virtual SendResult send(uint32_t to, const rcp& msg) = 0;
    virtual std::string status_json() = 0;
};

class DirectTransport : public RaftTransport {
    public:
    DirectTransport(uint32_t me, uint32_t nodes,
                    const std::vector<peerSenderconfig>& peers,
                    std::string bind_ip);
    bool start() override;
    void stop() override;
    SendResult send(uint32_t to, const rcp& msg) override;
    std::string status_json() override;

    private:
    uint32_t me_;
    uint32_t nodes_;
    std::string bind_ip_;
    std::map<uint32_t, std::unique_ptr<PeerSender>> peers_;
};

class RouterTransport : public RaftTransport {
    public:
    RouterTransport(uint32_t me, std::string router_ip,
                    uint16_t router_port, uint32_t nodes,
                    std::string bind_ip);
    bool start() override;
    void stop() override;
    SendResult send(uint32_t to, const rcp& msg) override;
    std::string status_json() override;

    private:
    uint32_t me_;
    uint32_t nodes_;
    std::string bind_ip_;
    std::unique_ptr<PeerSender> router_;
};

#endif
