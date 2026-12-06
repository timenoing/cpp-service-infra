#include "mq/raft/Raftnode.h"
#include <cstdio>
#include <cstdlib>

namespace {
inline bool raft_trace_on() {
    static const bool on = []() {
        const char* v = std::getenv("RAFT_TRACE_LOG");
        return v != nullptr && *v == '1';
    }();
    return on;
}
}  // namespace

#define RT(...) do { if (raft_trace_on()) std::fprintf(stderr, __VA_ARGS__); } while (0)
#define RFAIL(what) do {                                                        \
    std::fprintf(stderr,                                                       \
        "node %llu ASSERT %s Logs=%zu offs=%zu log_end=%llu fsync=%llu "       \
        "commit=%llu apply=%llu\n",                                            \
        (unsigned long long)me, (what), Logs.size(), log_offset.size(),        \
        (unsigned long long)log_end, (unsigned long long)fsync_idx,            \
        (unsigned long long)commit_idx, (unsigned long long)apply_idx);        \
    fatal_stop(what);                                                          \
} while (0)
#define RCHECK(cond, what) do { if (!(cond)) { RFAIL(what); } } while (0)

raftnode::raftnode(uint64_t peers_,mlog::io::File_io& io
,std::string path,std::string Log_path
) :peers(peers_),
io_(io),path_(path),log_path_(Log_path)
{

}
raftnode::~raftnode(){
    stop();
}
void raftnode::stop(){
    kill=true;
    if(raft.joinable())   raft.join();
    if(transport_) transport_->stop();
    inbox.close();
}
bool raftnode::rpc(uint32_t to, const rcp &msg){
    if(to == 0 || to == me) return false;
    if(!transport_) return false;
    const SendResult r = transport_->send(to, msg);
    if(r != SendResult::Ok){
        send_fail_total_.fetch_add(1, std::memory_order_relaxed);
        if(to < send_fail_by_to_.size()){
            send_fail_by_to_[to].fetch_add(1, std::memory_order_relaxed);
        }
        return false;
    }
    rpc_sent_.fetch_add(1, std::memory_order_relaxed);
    std::string encoded;
    if(raft_encode(to, static_cast<uint32_t>(me), encoded, msg)){
        bytes_sent_.fetch_add(encoded.size(), std::memory_order_relaxed);
    }
    return true;
}
bool raftnode::recover(){
    if(path_.empty() ||log_path_.empty()) return true;
    fd_ = io_.open(path_.c_str(), O_CREAT | O_RDWR, 0644);
    if (fd_ < 0) return false;
    log_fd_ = io_.open(log_path_.c_str(), O_CREAT | O_RDWR, 0644);
    if (log_fd_ < 0) { io_.close(fd_); fd_ = -1; return false; }
    if(!recover_headstate()){return false;}
    if(!recover_log()){return false;}
    if(!Logs.empty()&&Logs.back().term>term){
        term=Logs.back().term;
        votefor=-1; 
        if(!save_haedstate()){return false; }
    }
     apply_committed();
     return true;
}
bool raftnode::recover_headstate(){
    struct stat st;
     uint8_t buf[128]{};
     if(io_.fstat(fd_, &st)!=0) {
        return false;
     }
     if(st.st_size==0){
        term=0;
        commit_idx=0;
        votefor=-1;
        hs_seq_=0;
        hs_slot_=0;
        return save_haedstate();
     }
      if(io_.pread(fd_, buf, 128, 0)<40){
        return false;
      }
     if(st.st_size>=40&&st.st_size<104){ //一条有效的头
      if(read_u32_be(buf)!=RAFT_HEAD_MAGIC){return false; }
      if(io_.pread(fd_, buf, 40, 0)<40){return false; }
      if(read_u32_be(buf)!=RAFT_HEAD_MAGIC){
        return false;
      }
      if(!verify_crc(buf+8, 32, read_u32_be(buf+4))){return false; }
      hs_slot_=0;
      hs_seq_=read_u64_be(buf+8);
      term=read_u64_be(buf+16);
      votefor=read_u64_be(buf+24);
      commit_idx=read_u64_be(buf+32);
     }else if(st.st_size>=104){//两条有效的头,如果有多写检查过crc后截断
      bool crc1=verify_crc(buf+8, 32, read_u32_be(buf+4));
      bool crc2=verify_crc(buf+72, 32, read_u32_be(buf+68));
      if(read_u32_be(buf)!=RAFT_HEAD_MAGIC){crc1=false; }
      if(read_u32_be(buf+64)!=RAFT_HEAD_MAGIC){crc2=false; }
      uint64_t seq1=read_u64_be(buf+8);
      uint64_t seq2=read_u64_be(buf+72);
      if(crc1&&crc2){
       if(seq1>seq2){
        term=read_u64_be(buf+16);
      votefor=read_u64_be(buf+24);
      commit_idx=read_u64_be(buf+32);
      hs_seq_=read_u64_be(buf+8); 
      hs_slot_=0;
       }else{
        term=read_u64_be(buf+80);
      votefor=read_u64_be(buf+88);
      commit_idx=read_u64_be(buf+96);
      hs_seq_=read_u64_be(buf+72); 
      hs_slot_=1;
       }
      }else if(crc1){
       term=read_u64_be(buf+16);
      votefor=read_u64_be(buf+24);
      commit_idx=read_u64_be(buf+32);
      hs_seq_=read_u64_be(buf+8); 
      hs_slot_=0;
      }else if(crc2){
      term=read_u64_be(buf+80);
      votefor=read_u64_be(buf+88);
      commit_idx=read_u64_be(buf+96);
      hs_seq_=read_u64_be(buf+72); 
      hs_slot_=1;
      }else {return false;  }
     }
     return true;
}
bool raftnode::recover_log(){
    log_offset.clear();
    log_offset.push_back(16);
     struct stat st;
    if(io_.fstat(log_fd_, &st)!=0) {
        return false;
     }
     RT("recover_log enter node=%llu size=%lld commit=%llu fsync=%llu\n",
        (unsigned long long)me, (long long)st.st_size,
        (unsigned long long)commit_idx, (unsigned long long)fsync_idx);
     if(st.st_size==0){
        uint8_t hdr[16]{};
        write_u32_be(hdr, RAFT_LOG_MAGIC);
        if(io_.pwrite(log_fd_, hdr, 16, 0)!=16) return false;
        if(io_.fdatasync(log_fd_)!=0) return false;
        fsync_idx=0;
        log_end=16;
        RT("recover_log new node=%llu header=0x%08x\n",
           (unsigned long long)me, RAFT_LOG_MAGIC);
        RCHECK(commit_idx <= Logs.size()-1, "recover_log commit beyond fresh log");
        return true;
     }
     uint8_t data[128];
     uint32_t offset=16;
     if(st.st_size<16){return false; }
     if(io_.pread(log_fd_, data, 16, 0)<16){return false; }
     {
       uint32_t magic=read_u32_be(data);
       RT("recover_log node=%llu size=%lld magic=0x%08x\n",
          (unsigned long long)me, (long long)st.st_size, magic);
       if(magic!=RAFT_LOG_MAGIC){return false; }
     }
     while(st.st_size>offset){
        if(st.st_size-offset<4){
            io_.ftruncate(log_fd_, offset); //不完整消息截断
            break;
        }
        io_.pread(log_fd_, data, 4, offset);
          uint32_t len=read_u32_be(data);
        if(len<20||st.st_size-offset-4<len){
            io_.ftruncate(log_fd_, offset); //不完整消息截断
            break;
        }
        std::string body(len,'\0');
        if(io_.pread(log_fd_, &body[0], len, offset+4)!=(ssize_t)len){
            io_.ftruncate(log_fd_, offset);
            break;
        }   //data空间不够改用string缓冲
        std::string joined;
        joined.append(body.data(), 16);
        joined.append(body.data()+20, len-20);//去掉没用的crc
        if(!verify_crc(reinterpret_cast<const uint8_t*>(joined.data()),
                       joined.size(),
                       read_u32_be(reinterpret_cast<const uint8_t*>(body.data())+16))){
            io_.ftruncate(log_fd_, offset);
            break;
        }
        uint64_t rec_idx=read_u64_be(reinterpret_cast<uint8_t*>(&body[0]));
        if(rec_idx != Logs.size()){
            RT("recover_log index gap node=%llu got=%llu expect=%zu\n",
               (unsigned long long)me, (unsigned long long)rec_idx, Logs.size());
            RFAIL("recover_log index gap");
        }
        fsync_idx=rec_idx;
        Logs.push_back(Log{
            read_u64_be(reinterpret_cast<uint8_t*>(&body[0]) + 8),
            body.substr(20)});
        offset+=len+4;
        log_end=offset;
        log_offset.push_back(offset);
    }
    {
        struct stat st2;
        if(io_.fstat(log_fd_, &st2)==0){
            RT("recover_log done node=%llu entries=%zu fsync=%llu "
               "log_end=%llu size=%lld offs=%zu commit=%llu\n",
               (unsigned long long)me, Logs.size(),
               (unsigned long long)fsync_idx, (unsigned long long)log_end,
               (long long)st2.st_size, log_offset.size(),
               (unsigned long long)commit_idx);
            RCHECK(log_offset.size()==Logs.size(), "recover_log offset mismatch");
            RCHECK(fsync_idx==Logs.size()-1, "recover_log fsync_idx mismatch");
            RCHECK((uint64_t)st2.st_size==log_end, "recover_log size/log_end mismatch");
            RCHECK(commit_idx <= Logs.size()-1, "recover_log commit beyond log");
        }
    }
    return true;
}
bool raftnode::save_haedstate(){
    if(fd_<0){ return true;}
    uint8_t buf[64]{};
    write_u32_be(buf, RAFT_HEAD_MAGIC);
    write_u64_be(buf+8, hs_seq_+1);
    write_u64_be(buf+16, term);
    write_u64_be(buf+24, votefor);
    write_u64_be(buf+32, commit_idx);
    write_u32_be(buf+4, calculate_crc(buf+8, 32));
    int offset=0;
    if(hs_slot_==0){ offset=64;}
    if(io_.pwrite(fd_, buf, 64, offset)<64){
        return false;
    }
    if(io_.fdatasync(fd_)<0) {fatal_stop("fdatasync fail"); return false; }
    hs_seq_++;
    if(hs_slot_==0){hs_slot_=1;}
    else{hs_slot_=0; }
    return true;
}
void raftnode::becomefloower(uint32_t term_){
    if (term_ < term) return;
    status="floower";
    if(term_>term){
        term=term_;
        votecount=0;
        votefor=-1;
        save_haedstate();
    }
}
void raftnode::becomecandidate(){
    status="candidate";
    term++;
    votecount=1;
    votefor=me;
    save_haedstate();                                                                           
}
void raftnode::becomeleader(){
    std::fprintf(stderr, "node %llu leader term %llu\n",
             (unsigned long long)me, (unsigned long long)term);
    RT("becomeleader node=%llu term=%llu votecount=%d last=(%llu,%llu) Logs=%zu\n",
       (unsigned long long)me, (unsigned long long)term, votecount,
       (unsigned long long)(Logs.size()-1), (unsigned long long)Logs.back().term,
       Logs.size());
    status="leader";
    votecount=0;
    for(int i=0;i<=peers;i++){
        if(i==me) {
            continue;
        }
        preLogindex[i]=Logs.size()-1;
        prterm[i]=Logs.back().term;
    }
    commit_idx_team.clear();
    commit_idx_team.resize(peers+1, 0);
    save_haedstate();
}
std::string raftnode::status_json(){
    const uint64_t last_index = Logs.empty() ? 0 : Logs.size() - 1;
    const uint64_t last_term  = Logs.empty() ? 0 : Logs.back().term;
    std::string out;
    out.reserve(192);
    out += "{\"id\":";             out += std::to_string(me);
    out += ",\"role\":\"";         out += status; out += '"';
    out += ",\"term\":";           out += std::to_string(term);
    out += ",\"voted_for\":";
    if (votefor == static_cast<uint64_t>(-1)) out += "null";
    else                                      out += std::to_string(votefor);
    out += ",\"votecount\":";       out += std::to_string(votecount);
    out += ",\"commit_index\":";    out += std::to_string(commit_idx);
    out += ",\"apply_index\":";     out += std::to_string(apply_idx);
    out += ",\"last_log_index\":";  out += std::to_string(last_index);
    out += ",\"last_log_term\":";   out += std::to_string(last_term);
    out += ",\"log_entries\":";     out += std::to_string(last_index);
    out += ",\"peers\":";           out += std::to_string(peers);
    out += ",\"rpc_sent\":";        out += std::to_string(rpc_sent_.load());
    out += ",\"bytes_sent\":";      out += std::to_string(bytes_sent_.load());
    out += ",\"send_fail\":";       out += std::to_string(send_fail_total_.load());
    out += ",\"send_fail_by_to\":[";
    for(uint32_t i=1;i<=peers && i<send_fail_by_to_.size();i++){
        if(i!=1) out += ',';
        out += std::to_string(send_fail_by_to_[i].load());
    }
    out += "],\"transport\":";
    if(transport_) out += transport_->status_json();
    else           out += "{\"mode\":\"none\"}";
    out += '}';
    return out;
}
void raftnode::on_message(const inboundmsg& n){
   if(log_fd_ >= 0){
       RCHECK(log_offset.size()==Logs.size(), "on_message log_offset desync");
   }
   if(const auto* v=std::get_if<Requestvote>(&n.msg)){
    Requestvotereply m{};
    if(v->term>term){
    becomefloower(v->term);
    if(v->last_Logterm > Logs.back().term||
    (v->last_Logterm == Logs.back().term &&
     v->last_Logindex >= Logs.size()-1)) {
     m.vote=true;
    votefor=n.from;
    m.term=term;
    save_haedstate();
    }else{
        m.vote=false; 
        m.term=term;
    }
    }
    else if(v->term==term) {
        if(votefor==v->requseter_id){
            m.vote=true;
            votefor=n.from;
            save_haedstate();
         } 
    if(votefor == -1 &&
    ((v->last_Logterm > Logs.back().term) ||
     (v->last_Logterm == Logs.back().term &&
      v->last_Logindex >= Logs.size()-1))) {
            m.vote=true; 
            votefor=n.from;
            save_haedstate();
    }
    m.term=term;
    }
    else {
        m.vote=false; 
        m.term=term; }
    rpc(n.from,m);
    RT("vote-req node=%llu from=%u req_term=%llu my_term=%llu my_last=(%llu,%llu) "
       "cand_last=(%llu,%llu) granted=%d votefor=%lld\n",
       (unsigned long long)me, (unsigned)n.from,
       (unsigned long long)v->term, (unsigned long long)term,
       (unsigned long long)(Logs.size()-1), (unsigned long long)Logs.back().term,
       (unsigned long long)v->last_Logindex, (unsigned long long)v->last_Logterm,
       (int)m.vote, (long long)votefor);
   } if(const auto* v=std::get_if<Requestvotereply>(&n.msg)){
    RT("vote-reply node=%llu from=%u reply_term=%llu my_term=%llu vote=%d "
       "stale=%d votecount=%d\n",
       (unsigned long long)me, (unsigned)n.from,
       (unsigned long long)v->term, (unsigned long long)term,
       (int)v->vote, (int)(v->term != term), votecount);
    if(v->term>term){
        becomefloower(v->term);
         return;}
    if(v->vote&&v->term==term){
        votecount++;
    }
   } if(const auto* v=std::get_if<AppendEntries>(&n.msg)){
    AppendEntriesreply m{};
    if(v->leader_term==term&&status=="leader"){
        becomefloower(v->leader_term);
        return;
    }
    if(v->leader_term<term){
      m.term=term;
      rpc(n.from, m);  
      return;
     }
    if(v->leader_term>=term){becomefloower(v->leader_term); }
    if(v->preLogindex<Logs.size()-1&&v->leader_term==term){
        uint64_t keep=v->preLogindex;
        if(keep<commit_idx){ keep=commit_idx; }
        if(keep>=Logs.size()){ fatal_stop("truncate beyond log"); }
        RT("truncate-pre node=%llu term=%llu pre=%llu prterm=%llu "
           "keep=%llu commit=%llu Logs=%zu offs=%zu fsync=%llu log_end=%llu\n",
           (unsigned long long)me, (unsigned long long)term,
           (unsigned long long)v->preLogindex, (unsigned long long)v->prterm,
           (unsigned long long)keep, (unsigned long long)commit_idx,
           Logs.size(), log_offset.size(),
           (unsigned long long)fsync_idx, (unsigned long long)log_end);
        RCHECK(keep + 1 <= log_offset.size(),
               "truncate would zero-pad log_offset");
        Logs.resize(keep+1);
        log_offset.resize(Logs.size());
        cut_log(log_offset.back());
        if(fsync_idx>=Logs.size()){fsync_idx=Logs.size()-1; }
        m.follower_len=Logs.size();
        m.xterm=Logs.back().term;
        m.xindex=Logs.size()-1;
        m.term=term;
        rpc(n.from, m);
        return; }
    if(v->preLogindex==Logs.size()-1&&v->leader_term==term){
        if(v->prterm==Logs.back().term){
            if(!v->entries.empty()){
            Logs.insert(Logs.end(), std::make_move_iterator(v->entries.begin()), 
                std::make_move_iterator(v->entries.end()));//唯一增加日志路径
            flush_logs();
            }
            advance_commit(v->leader_commit);
            m.success=true; 
            m.follower_len=Logs.size();
            m.xindex=Logs.size()-1;           
            m.term=term;
            rpc(n.from, m); 
            return;
         }
        else{
        if(v->preLogindex==0||v->preLogindex<=commit_idx){ fatal_stop("conflict below commit"); }
        uint64_t keep=v->preLogindex-1;
        RT("truncate-conflict node=%llu term=%llu pre=%llu prterm=%llu "
           "keep=%llu commit=%llu Logs=%zu offs=%zu fsync=%llu log_end=%llu\n",
           (unsigned long long)me, (unsigned long long)term,
           (unsigned long long)v->preLogindex, (unsigned long long)v->prterm,
           (unsigned long long)keep, (unsigned long long)commit_idx,
           Logs.size(), log_offset.size(),
           (unsigned long long)fsync_idx, (unsigned long long)log_end);
        RCHECK(keep + 1 <= log_offset.size(),
               "conflict truncate would zero-pad log_offset");
        Logs.resize(keep+1);
        log_offset.resize(Logs.size());
        cut_log(log_offset.back());
        if(fsync_idx>=Logs.size()){fsync_idx=Logs.size()-1; }
        m.term=term;
        m.xindex=Logs.size()-1; m.follower_len=Logs.size();
        rpc(n.from, m);
        return;
        }
     }
     if(v->preLogindex>Logs.size()-1&&v->leader_term==term){m.xindex=-1; 
        m.term=term;
        m.xterm=Logs.back().term;
         m.follower_len=Logs.size();
         rpc(n.from, m); 
         return; }
   } if(const auto* v=std::get_if<AppendEntriesreply>(&n.msg)){
    if(v->term>term){ 
        becomefloower(v->term);
    }
    if(status!="leader"||v->term!=term){return; } 
     if(v->success){
     RCHECK(v->follower_len <= Logs.size(), "reply follower_len beyond log");
     if(v->follower_len>=1){
        preLogindex[n.from]=v->follower_len-1;
        prterm[n.from]=Logs[v->follower_len-1].term;
     }
     commit_idx_team[me]=Logs.size()-1;
     commit_idx_team[n.from]=v->xindex;
     std::multiset<uint64_t> sort;
     for(int i=1;i<=peers;i++){
        sort.insert(commit_idx_team[i]);
     }
     auto it=sort.begin();
     std::advance(it, peers/2);
     auto mid=*it;
     RT("commit-calc node=%llu term=%llu from=%u xindex=%llu "
        "follower_len=%llu mid=%llu commit=%llu Logs=%zu offs=%zu fsync=%llu\n",
        (unsigned long long)me, (unsigned long long)term,
        (unsigned)n.from, (unsigned long long)v->xindex,
        (unsigned long long)v->follower_len, (unsigned long long)mid,
        (unsigned long long)commit_idx, Logs.size(), log_offset.size(),
        (unsigned long long)fsync_idx);
     RCHECK(mid <= fsync_idx, "commit-calc beyond flushed");
      if(mid>=Logs.size()) return;
     if(commit_idx<mid&&term==Logs[mid].term){
        commit_idx=mid;
        if(!save_haedstate()){fatal_stop("persist commit"); }
        apply_committed();
     }
     }else {
        if(v->xindex==-1){
            preLogindex[n.from]=v->follower_len-1;
            prterm[n.from]=Logs[v->follower_len-1].term;
        }else{
            uint64_t hi = std::min<uint64_t>(v->xindex, Logs.size() - 1);
            uint64_t lo = 0;
            while (lo < hi) {
                uint64_t mid = (lo + hi + 1) / 2;
                if (Logs[mid].term <= v->xterm) lo = mid;
                else hi = mid - 1;
            }
            preLogindex[n.from]=lo;
            prterm[n.from]=Logs[lo].term;
        }
     }
   }if(const auto* v=std::get_if<Proposee>(&n.msg)){
    if(status!="leader"){
        return;
    }
    RT("propose node=%llu term=%llu Logs=%zu offs=%zu commit=%llu "
       "fsync=%llu log_end=%llu\n",
       (unsigned long long)me, (unsigned long long)term, Logs.size(),
       log_offset.size(), (unsigned long long)commit_idx,
       (unsigned long long)fsync_idx, (unsigned long long)log_end);
    Logs.push_back(Log{term,v->data});
    flush_logs();
   }
   
}
void raftnode::select(){
    thread_local std::mt19937 gen(rd()); 
    std::uniform_int_distribution<> distrib(150, 300);
    int timeout_ms=distrib(gen);
    auto deadline=std::chrono::steady_clock::now()+std::chrono::milliseconds(150+timeout_ms);
    becomecandidate();
    Requestvote m{};
        if(status!="candidate"){
            return; 
        } 
        m.requseter_id=me;
        m.term=term;
        m.last_Logindex=Logs.size()-1;
        m.last_Logterm=Logs.back().term;
    for(int i=0;i<=peers;i++){
        if(i==me){continue; }
        rpc(i, m);
    }
   while(std::chrono::steady_clock::now()<deadline){
    auto r = inbox.wait_pop(box, 50);
  if (r == Popstatic::Ok) {
   on_message(box);
    if(status!="candidate"){
            return; 
     }else if(votecount>=peers/2+1){
    becomeleader();
    return;
     } 
   }
   }
   
}
void raftnode::heartbeating(){
    while(!raft_kiii()){
         auto deadline=std::chrono::steady_clock::now()+std::chrono::milliseconds(100);
        if(status!="leader"){ std::printf("notleader"); return; }
         while(std::chrono::steady_clock::now()<deadline){
        auto remaining_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
             deadline - std::chrono::steady_clock::now()
             ).count();
         auto r = inbox.wait_pop(box, remaining_ms);
         if(r==Popstatic::Ok){
         on_message(box);  //处理完所有消息
         }else if(r==Popstatic::Timeout){
         }else if(r==Popstatic::Close){
            return;
         }
        if(status!="leader"){
         return;
        }
         }
         flush_logs();
         AppendEntries m{};
        m.leader_commit=commit_idx;
        m.leader_id=me;
        m.leader_term=term;
        for(int i=0;i<=peers;i++){
            if(i==me){
                continue;
            }
            m.preLogindex=preLogindex[i];
            m.prterm=prterm[i];
           if(m.preLogindex+1<Logs.size()){
            m.entries.assign(Logs.begin()+m.preLogindex+1,Logs.end());
           }else{m.entries.clear(); }
            rpc(i, m);
        }
    }
}

bool raftnode::raft_kiii(){
    return kill;
}
void raftnode::raft_killed(){
    kill=true;
    peers=-1;
}

bool raftnode::start(const raftconfig& config){
    Logs.push_back( Log{});
    me=config.me;
    if(me < 1 || me > peers){
        std::fprintf(stderr, "node %llu: bad id (nodes=%llu)\n",
                     (unsigned long long)me, (unsigned long long)peers);
        return false;
    }
    commit_idx_team.resize(peers+1, 0);
    preLogindex.resize(peers+1, 0);
    prterm.resize(peers+1, 0);

    const bool has_router = !config.router_ip.empty() && config.router_port != 0;
    if(config.mode == TransportMode::Direct){
        if(has_router){
            std::fprintf(stderr,
                "node %llu: direct mode needs peers and no router\n",
                (unsigned long long)me);
            return false;
        }
        std::vector<bool> seen(peers+1, false);
        for(const auto& p : config.peers){
            if(p.id < 1 || p.id > peers || p.id == me || seen[p.id]){
                std::fprintf(stderr, "node %llu: bad peer id %u\n",
                             (unsigned long long)me, p.id);
                return false;
            }
            seen[p.id] = true;
        }
        if(config.peers.size() + 1 != peers){
            std::fprintf(stderr,
                "node %llu: direct mode peer count mismatch (%zu/%llu)\n",
                (unsigned long long)me, config.peers.size(),
                (unsigned long long)peers);
            return false;
        }
        transport_ = std::make_unique<DirectTransport>(
            static_cast<uint32_t>(me), static_cast<uint32_t>(peers),
            config.peers, config.bind_ip);
    }else{
        if(!has_router || !config.peers.empty()){
            std::fprintf(stderr,
                "node %llu: router mode needs router addr and no peers\n",
                (unsigned long long)me);
            return false;
        }
        transport_ = std::make_unique<RouterTransport>(
            static_cast<uint32_t>(me), config.router_ip, config.router_port,
            static_cast<uint32_t>(peers), config.bind_ip);
    }
    if(!transport_ || !transport_->start()){return false; }
    epoll_.set_handler([this](const std::string& payload) -> std::string {
        inboundmsg m;
        uint32_t to=0;
        if (!raft_code(payload,to, m.msg, m.opcode, m.from)) return {};
        if(to!=0 && to!=me){
            return {};
        }
        if (std::holds_alternative<Status_query>(m.msg)) return status_json();
        m.bytes = payload.size();
        inbox.try_push(std::move(m));
        return {};
    });
    if(!recover()){return false;}
    try {
    raft=std::thread ([&]{
    this->ticker();
   });
   } catch (...) {
   return false;
   }
    epoll_.set_bind_ip(config.bind_ip);
    epoll_.start(config.listen_port);
    stop();
    return true;
}
void raftnode::ticker(){
    thread_local std::mt19937 gen(rd()); 
    while(!raft_kiii()){
        if(status=="leader"){
            heartbeating();
        }
        std::uniform_int_distribution<> distrib(150, 300);
        int timeout_ms=distrib(gen);
        auto r=inbox.wait_pop(box, timeout_ms+150);
        if(r==Popstatic::Ok){
            on_message(box);
        }else if(r==Popstatic::Timeout){
            select();
        }
    }
}
std::string raftnode::make_frame(uint64_t i, const Log& l) {
    std::string frame;
    frame.resize(4 + 20 + l.msg.size());
    uint8_t* p = reinterpret_cast<uint8_t*>(&frame[0]);
    write_u32_be(p,      static_cast<uint32_t>(20 + l.msg.size()));  
    write_u64_be(p + 4,  i);                                         
    write_u64_be(p + 12, l.term);                                   
    if (!l.msg.empty()) {
        std::memcpy(p + 24, l.msg.data(), l.msg.size());
    }
    std::string covered;
    covered.reserve(16 + l.msg.size());
    covered.append(frame, 4, 16);          // index + term
    covered.append(frame, 24, l.msg.size());
    write_u32_be(p + 20, calculate_crc(
        reinterpret_cast<const uint8_t*>(covered.data()), covered.size()));

    return std::move(frame);
}
bool raftnode::flush_logs(){
    RT("flush enter node=%llu Logs=%zu offs=%zu fsync=%llu log_end=%llu\n",
       (unsigned long long)me, Logs.size(), log_offset.size(),
       (unsigned long long)fsync_idx, (unsigned long long)log_end);
    RCHECK(log_end >= 16, "flush offset below header");
    if (log_fd_ < 0) {
    for (uint64_t i = fsync_idx + 1; i < Logs.size(); ++i) {
        log_end += 4 + 20 + Logs[i].msg.size();
        log_offset.push_back(log_end);
    }
    fsync_idx = Logs.size() - 1;
    return true;
}
    if(fsync_idx+1>=Logs.size())  {return true; }
    std::string buf;
    std::vector<uint64_t> recode;
    uint64_t offset=log_end;
    for(uint64_t i=fsync_idx+1;i<Logs.size();i++){
       std:: string f=make_frame(i,Logs[i]);
       offset+=f.size();
       recode.push_back(offset);
       buf+=f;
    }
    uint64_t off=0;
    while(off<buf.size()){
        ssize_t n=io_.pwrite(log_fd_, buf.data()+off, buf.size()-off, log_end+off);
        if (n <= 0) fatal_stop("pwrite raftlog");
        off+=n;
    }
    if (io_.fdatasync(log_fd_) != 0) fatal_stop("fdatasync raftlog");
    for(auto& o:recode){log_offset.push_back(std::move(o)); }
    log_end+=buf.size();
    fsync_idx=Logs.size()-1;
    {
        struct stat st;
        if(io_.fstat(log_fd_, &st)==0){
            RT("flush done node=%llu wrote=%zu Logs=%zu offs=%zu "
               "fsync=%llu log_end=%llu size=%lld\n",
               (unsigned long long)me, buf.size(), Logs.size(),
               log_offset.size(), (unsigned long long)fsync_idx,
               (unsigned long long)log_end, (long long)st.st_size);
            RCHECK((uint64_t)st.st_size==log_end, "flush size/log_end mismatch");
            RCHECK(log_offset.size()==Logs.size(), "flush offset mismatch");
            RCHECK(fsync_idx==Logs.size()-1, "flush fsync_idx mismatch");
        }
    }
    return true;
}
bool raftnode::cut_log(uint64_t end){
    struct stat st;
    if(io_.fstat(log_fd_, &st)==0){
        RT("cut_log node=%llu end=%llu log_end=%llu size=%lld "
           "Logs=%zu offs=%zu fsync=%llu commit=%llu\n",
           (unsigned long long)me, (unsigned long long)end,
           (unsigned long long)log_end, (long long)st.st_size,
           Logs.size(), log_offset.size(), (unsigned long long)fsync_idx,
           (unsigned long long)commit_idx);
        RCHECK(end >= 16, "cut_log below header");
        RCHECK(end <= log_end, "cut_log extends log");
        RCHECK((uint64_t)st.st_size >= end, "cut_log beyond file size");
    }
   log_end = end;
    if (log_fd_ < 0) return true;
    if (io_.ftruncate(log_fd_, end) < 0) { fatal_stop("ftruncate raftlog"); return false; }
    {
        struct stat st2;
        if(io_.fstat(log_fd_, &st2)==0){
            RCHECK((uint64_t)st2.st_size==end, "cut_log size mismatch");
        }
        uint8_t magic[4]{};
        if(io_.pread(log_fd_, magic, 4, 0)==4){
            RCHECK(read_u32_be(magic)==RAFT_LOG_MAGIC,
                   "raftlog header lost after cut");
        }
    }
    return true;
}
[[noreturn]] void raftnode::fatal_stop(const char* what) {
    std::fprintf(stderr, "node %llu fatal: %s errno=%d\n",
                 (unsigned long long)me, what, errno);
    kill = true;
    std::_Exit(2);
}
void raftnode::apply_committed(){
    uint64_t targrt=commit_idx;
    while(apply_idx<targrt){
        uint64_t next=apply_idx+1;
        if(next>=Logs.size()) break;
        if(apply_cb) apply_cb(next, Logs[next].term, Logs[next].msg);
        apply_idx = next;                  
    }
}
void raftnode::advance_commit(uint64_t new_commit){
    uint64_t last=Logs.size()-1;
    if(new_commit>last) new_commit=last;
    if(new_commit<=commit_idx) return;
    RT("advance_commit node=%llu new=%llu commit=%llu fsync=%llu Logs=%zu\n",
       (unsigned long long)me, (unsigned long long)new_commit,
       (unsigned long long)commit_idx, (unsigned long long)fsync_idx,
       Logs.size());
    RCHECK(new_commit <= fsync_idx, "advance_commit beyond flushed");
    commit_idx=new_commit;
    if(!save_haedstate()) {fatal_stop("persist commit"); }
    apply_committed();
}
