#ifndef  RAFTNODE
#define RAFTNODE
#include <set>
#include <random>
#include <array>
#include <atomic>

#include "mq/raft/raft_message.h"
#include "Epoll.h"
#include "mq/raft/raft_inbox.h"
#include "mq/raft/raft_transport.h"
#include "mq/io/File_io.h"
constexpr uint32_t RAFT_HEAD_MAGIC =0x52485354;
constexpr uint32_t RAFT_LOG_MAGIC =0x524C4F47;
struct raftconfig{
    TransportMode mode = TransportMode::Direct;
    uint32_t me=0;
    uint16_t listen_port=0;
    std::string bind_ip = "127.0.0.1";
    uint16_t router_port=0;
    std::string router_ip;
    std::vector<peerSenderconfig> peers;
};

class raftnode{
      public:
      raftnode(uint64_t peers_,mlog::io::File_io& io_,
            std::string path,std::string log_path
       );
       ~raftnode();
      bool start(const raftconfig& config);
      bool recover();
      bool recover_headstate();
      bool recover_log();
      bool save_haedstate();
      void ticker();
      void select();
      void heartbeating();
      void becomeleader();
      void becomecandidate();
      void becomefloower(uint32_t term);
      void on_message(const inboundmsg& m);
      void apply_committed();
      void advance_commit(uint64_t new_commit);     
      std::string status_json();
      void raft_killed();
      bool raft_kiii();
      bool rpc(uint32_t to, const rcp& msg);
      void stop();
      [[noreturn]] void fatal_stop(const char* what);
      std::string make_frame(uint64_t i,const Log& l);
      bool flush_logs();
      bool cut_log(uint64_t end);
      void set_apply(std::function<void(uint64_t, uint64_t, const std::string&)> cb) {
      apply_cb = std::move(cb);
      }
      uint64_t find_(uint64_t num_,uint64_t xterm);
      private:
      std::atomic<uint64_t> apply_idx{0};
      std::function<void(uint64_t index, uint64_t term, const std::string& payload)> apply_cb;
      std::vector<uint64_t> log_offset;
      uint64_t log_end=16;
      uint64_t fsync_idx=0;
      std::thread raft;
      mlog::io::File_io& io_;
      int fd_=-1;
      int log_fd_=-1;
      std::string path_;
      std::string log_path_;
      bool kill=false;
      uint64_t peers=0;
      uint32_t term=0;
      uint64_t me=0;
      std::atomic<uint64_t> commit_idx=0;
      std::vector<uint64_t> commit_idx_team;
      std::string status="floower";
      std::vector<Log> entries{};
      uint64_t votefor=-1;
      int votecount=0;
      std::vector<uint64_t> preLogindex;
      std::vector<uint64_t> prterm;
      std::vector<Log> Logs;
      inboundmsg box;
      Raft_inbox inbox;
      Epoll epoll_;
      std::unique_ptr<RaftTransport> transport_;
      std::atomic<uint64_t> rpc_sent_{0};
      std::atomic<uint64_t> bytes_sent_{0};
      std::atomic<uint64_t> send_fail_total_{0};
      std::array<std::atomic<uint64_t>, 64> send_fail_by_to_{};
      std::random_device rd;
      uint64_t hs_seq_ = 0;     // 上次写入的 seq
       int hs_slot_ = 0;        //上次写入成功的槽
};
#endif