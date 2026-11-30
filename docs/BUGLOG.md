# BUGLOG

记录项目演进过程中踩到、定位、修复（或挂账）的每一个 BUG。
每条按六要素写：是什么 / 在哪 / 谁碰 / 为什么 / 怎么修 / 怎么验。
格式约定：状态为 已修（附提交号）或 欠账（待修）。

---

## 1. stopping 未初始化——启动即可能静默退出 【已修】

- **是什么**：`std::atomic<bool> stopping;` 只声明不置值，内存内容是随机比特。
- **在哪**：`include/Epoll.h` 成员声明处。
- **谁碰**：`start()` 主循环第一圈 `if(stopping)`（src/Epoll.cpp）。若随机值非零，服务器一起来就进退出流程：关 listen → 排干（空载立即通过）→ 静默退出，日志表现为"成功启动"紧跟"优雅退出"。
- **为什么**：atomic 与普通 bool 一样，声明不等于初始化，读到的是上一进程残留的内存。
- **怎么修**：`std::atomic<bool> stopping{false};`
- **怎么验**：启动后主循环正常运行不触发退出分支。

## 2. Nagle + 延迟 ACK 打架——流水线延迟尾部 50ms 【已修 8a7ab51】

- **是什么**：服务端 accepted socket 默认开 Nagle，客户端默认开延迟 ACK（Linux 底线 40ms），流水线模式下互相等待。
- **在哪**：`onaccept` 未对 client socket 设 `TCP_NODELAY`。
- **谁碰**：所有 in-flight>1 的连接（bench_client -d 流水线）。
- **为什么**：一问一答时 ACK 搭请求包的车，永不相撞；流水线时客户端灌完请求无数据可发，延迟 ACK 干等 40ms 才回，服务端 Nagle 攥住后续小包——一批响应只有第 1 个快，其余全卡 ACK 定时器。
- **怎么修**：onaccept 中 `setsockopt(client, IPPROTO_TCP, TCP_NODELAY, ...)`。
- **怎么验**：c=2 n=200 s=128 d=10：P99 51.2ms → 0.56ms（↓91 倍），QPS 6.7K → 70K。
- **教训**：延迟敏感框架，服务端小包攒包语义是错的；P50/P99 分布形状（批次头部快、尾部整齐卡在 40ms 倍数）是 Nagle 的指纹。

## 3. accept 慢排空——连接风暴下 fd 积压、秒级尾延迟 【已修，见 fix 提交】

- **是什么**：`onaccept` 每轮 epoll 唤醒只 accept 一个连接。
- **在哪**：src/Epoll.cpp `onaccept`。
- **谁碰**：并发建连 > accept 消化速率的任何场景（500 并发建连即现形）。
- **为什么**：水平触发下 listen 虽会持续可读，但每轮 epoll_wait 循环还夹着海量业务事件，accept 速率跟不上建连速率；连接滞留内核队列，排队时间被灌入其上消息的延迟。
- **怎么修**：onaccept 改 `while(1)` 排干循环，`EAGAIN/EWOULDBLOCK` 退出。
- **怎么验**：负载中 fd 快照 290/505 → 508/505 齐；d=10 流水线 P99 3104ms → 58.5ms。

## 4. listen backlog=128 溢出——SYN-ACK 重传固定 1s 尾巴 【已修，见 fix 提交】

- **是什么**：并发建连超过 backlog 时，溢出连接卡 SYN 队列，触发 SYN-ACK 重传（Linux 定时器 1s），建连侧以为已建立、发出的消息延迟被抬高约 1s。
- **在哪**：src/Epoll.cpp `create_fd` 中 `listen(mlisten, 128)`。
- **谁碰**：连接风暴（>128 并发 connect）。
- **为什么**：accept 队列满后新 SYN 无法入队完成三次握手，客户端阻塞 connect 返回后立即发数据，服务端其实尚未握手完成。
- **怎么修**：backlog 128 → 1024。
- **怎么验**：判别实验——c=120（backlog 内）P999=9.1ms 无尾巴；c=500 P999=1078ms，数字与 SYN 重传定时器精确吻合；改后 c=500 P999 16.3ms。
- **教训**：秒级尾巴先查 TCP 重传定时器（1s/2s/4s 指数退避），别急着怀疑业务代码。

## 5. epoll 事件数组容量 256 截断风险 【已修，见 fix 提交】

- **是什么**：`ev64[256]` 配 500 连接时单轮事件批量可达数百，数组截断。
- **在哪**：include/Epoll.h `ev64[256]` + src/Epoll.cpp 两处 `epoll_wait` 的 maxevents。
- **怎么修**：256 → 512 同步三处。
- **怎么验**：500 连接下无事件丢失（正确性长跑 PASS）。水平触发下截断不丢事件（下轮继续报），但会增加唤醒轮次。

## 6. EMFILE 忙等——fd 打满后空转烧核 【已修，见 fix 提交】

- **是什么**：accept 返回 EMFILE/ENFILE 时直接 return，但 listen 水平触发永远可读 → epoll_wait 立即返回 → accept 再失败 → **纯忙等死循环**，CPU 单核 100%，零产出。
- **在哪**：src/Epoll.cpp `onaccept` 的 `errno == EMFILE || errno == ENFILE` 分支。
- **谁碰**：fd 配额用尽 + backlog 里还有存货的任何时刻（生产环境 fd 泄漏、突发建连高峰都会撞）。
- **实锤方法**：`ulimit -n 60` 起服务器，200 个只连不发空连接挂着（fd=60 打满），CPU 74.5%→83.1%，TIME 持续增长，STAT=R。
- **怎么修**：预留 fd 泄洪——构造时 `idle_fd=open("/dev/null")` 占位；accept 撞 EMFILE/ENFILE 时：`close(idle_fd)` 腾槽 → `accept()` 拿一个真连接 → **立即 `close(client)` 拒绝**（泄洪本体）→ 重开 `/dev/null` 占位归还槽。单线程保证 close 与 open 之间无第三方抢槽，重开必成。
- **怎么验**：ulimit 60 + 200 空连接：CPU 83% 空转 → **0.1%、TIME 零增长、STAT=Sl**。
- **教训**：先退款再申请，永远别问自己没有的槽；EMFILE 分支"处理失败"不等于"处理事件"，水平触发的可读不会消失。
- **多实例注意事项**（多 reactor 实测抓到的回归）：泄洪四步舞"先退款再申请"**单线程自洽**；多 reactor 共享**进程级 fd 表**时会被并发打断——A 退的槽被 B 的 accept 抢走 → A 的 `open` 撞满载失败 → idle_fd=-1 永久丢失 → 此后"close(-1)无效、accept 失败、open 失败"零进展空转（实测 n=2 双实例 CPU 149%→166% 饱和）。修法：`g_mutex` 进程级互斥包住四步（锁仅覆盖 EMFILE 罕见路径，正常 accept 零开销）。修复后 n=2 双实例 fd 打满 CPU **0.0%**。fd 表是进程级共享资源，任何"预留 fd"技法在多线程下都需要原子化。

## 7. g_epoll 头文件 static——每个编译单元一份副本 【已修，见 feat 提交】

- **是什么**：`static Epoll* g_epoll` 写在头文件，每个 include 它的 .cpp 各有一份 nullptr 副本。
- **在哪**：include/Epoll.h 文件尾部。
- **为什么能跑**：on_signal 定义在 Epoll.cpp，读的是本 TU 那份被构造函数赋值的副本。单实例 + 单 TU 现状下安全。
- **风险**：任何其他 TU 读 g_epoll 都是 nullptr；多 Epoll 实例时信号路由错误。
- **怎么修**：升级为注册表——`static std::vector<Epoll*> g_instance`（Epoll.cpp 文件级，全程序唯一），构造 `push_back(this)` 登记、析构 `find+erase` 注销，on_signal 遍历注册表**逐实例 stopping+按铃**（每个 reactor 只听自己 done.fd() 的铃声，缺一不可）。头文件死副本删除。
- **衍生雷（多 reactor 实测段错误）**：注册表是 vector，**多线程并发构造**时 push_back 竞态 → 堆损坏，服务器启动即段错误（首次 50K 压测抓到，此前双实例多次启动未触发=典型竞态）。修法：主线程**顺序构造** `std::vector<std::unique_ptr<Epoll>>`（unique_ptr 指针稳定，登记的 this 永不失效），线程只跑 `start()`，对象生命周期跨 join——注册表变更全程单线程，竞态从根上消失。
- **教训**：注册表类全局结构的写操作必须单线程化或加锁；"构造放线程里"看起来优雅，实际把登记变成了并发写。

## 8. 优雅退出 deadline 只管 epoll 层，进程退出可超 deadline 【已修，见 fix 提交】

- **是什么**：排干期 deadline(3s) 准点停止收发，但 `~Epoll` 中线程池析构要**排干整个 worker 队列才 join**，剩余任务继续执行完，进程退出时间超出 deadline。
- **在哪**：src/ThreadPool.cpp `~ThreadPool`（`stopping && tasks.empty()` 才退出，队列非空继续消费）。
- **实测**：200 条 SLOW(100ms) 在途 + SIGTERM：epoll 层 3s 准点，进程 4.5s 退出（剩余 80 任务 × 100ms / 4 worker）。
- **影响**：echo 无感；MQ 慢任务场景退出时间不可控。
- **怎么修**：workerLoop 退出条件 `stopping && tasks.empty()` → `stopping`——见 stopping 即退，未开工任务即弃；析构无条件 join（worker 即退故 join 近瞬时）。曾试图用 detach/空分支代替 join，两条都是雷：joinable 线程析构触发 std::terminate（每次优雅退出 abort）；detached 线程在 ~Epoll 成员析构后执行引用已死成员的任务（UAF）。**join 的速度由 worker 何时返回决定，不需要 detach**。
- **怎么验**：deadline 实验 4536ms → **3125ms**；全程 exit=0 无 abort；回归 smoke 7/7。
- **教训**：关停语义是池子自己的设计决定，不许调用侧 hack；"排干"和"丢弃"是两种合法契约，MQ 期需要"排干再关"时再加带真语义的 shutdown 开关。

## 9. senddata 直发绕队列——响应流帧错位 【已修，见 fix 提交】

- **是什么**：`senddata` 无条件先试直发，`Outbuffer` 非空时不检查就 send()——新响应插队进内核，排到队列里待发的旧尾巴**前面**。
- **在哪**：src/net/Connection.cpp `senddata` / `handwrite` 双写入口。
- **谁碰**：内核发送缓冲被灌满的时刻——test_client 50 条×~32KB≈1.6MB 批次流水线正好压到；bench_client 单飞小包永远灌不满（30 万条 --check 全过的盲区）。
- **为什么**：TCP 只保证按 send() 调用序进内核；`Outbuffer` 里的字节晚一步才进内核 → 线上字节序 `R1头|R2|R1尾`，客户端解码器帧边界错位并级联污染后续帧。
- **指纹**：FAIL 成对出现于相邻序号、长度互换（如 sent 63439/recv 36531 + sent 36531/recv 63439）。
- **怎么修**：单写者不变量——队列非空禁止直发，一律 append；直发只许一次 send，发不完/没发出全部进队列，`handwrite` 独家排空。
- **怎么验**：修复前 test_client -n 1000 连续 bad=13/5；修复后 **30 万+ 消息零失败**（68×tc1000 + 10×tc5000 + 并发 5×3×10000 + 大包 --check 4000 条）；排查链：messagedecode 七种切法（65536/4096/1024/7/4/1）50 帧零错、Donequeue push/drain 双侧加锁核实、ondone fd+conn_id 双验——逐项排除后锁定。
- **教训**：一条 socket 只能有一个写入口；"失败才进队列"是残料暂存，不是队列化；B 阶段执行权转移时埋下，大包流水线引爆，潜伏两代版本。

---

## 10. 3A churn 用例随机停 3/5 节点——自己丢 quorum 导致假失败 【已修（测试缺陷）】

- **是什么**：`test_partition.Partition.test_term_never_decreases` 每轮从“非 leader”里随机挑一个节点 `pause/resume`，没有限制累计暂停数；随机序列可能停到 3/5，集群失去多数派，后续 `check_one_leader(3.0)` 必然超时，看起来像 Raft 选不出主。
- **在哪**：`test/fault/test_partition.py` 的 `test_term_never_decreases`（10 轮抖动循环）。
- **谁碰**：3A soak。2026-11-26 按 6.824 分组跑 3A×20（`test_election` / `test3a` / `test_partition` 各 20）时，`test_partition #11` 命中；把这条用例单独复跑 10 次，又命中 1 次。
- **为什么**：`victim = random.choice([i for i in range(1, 6) if i != leader])` 不排除已暂停的节点；本轮 victim 与上轮不同时，上轮节点继续暂停，`paused` 只增不减。5 节点 quorum=3，停 3 个后 candidate 最多拿 2 票。失败快照：`{1:None, 3:None, 4:None, 2:candidate term=12 votecount=2, 5:floower term=12}`，节点 2 只有自己 + 节点 5 两票。
- **怎么修（已实施）**：把同时暂停的节点数压到 `n/2` 以下。`test_term_never_decreases` 现在每轮先检查 `len(cfg.paused) >= 2` 就恢复一个，再从“非 leader 且未暂停”里挑 victim：
  ```python
  if len(cfg.paused) >= 2:
      cfg.resume(random.choice(sorted(cfg.paused)))
      ...
      leader = cfg.check_one_leader(3.0)
  choices = [i for i in range(1, 6)
             if i != leader and i not in cfg.paused]
  if not choices:
      continue
  cfg.pause(random.choice(choices))
  ```
  这样 5 节点始终至少 3 个可达，churn 照样保留。
- **怎么验**：修复前单条用例 10 次 9/10、整组 ×10 出现 49/50；修复后 `test_partition` 单跑 20/20（4 worker），旧套件 ×10 50/50。
- **备注**：这是测试注入缺陷，不是 Raft 实现缺陷；同一轮 3B 20/20、3C 20/20，旧 leader 落盘截断用例 10/10。

---

## 11. RequestVote 高 term 不更新——隔离旧 leader 与新 leader 互相拒绝，选举死锁 【已修，见本轮提交】

- **是什么**：RequestVote 收到更高 term 时，只有 candidate 的 `last_Logindex >= 本地最后 index` 才 `becomefloower`；日志更短就拒绝投票，**同时也不更新自己的 term**。结果“高 term 短日志”节点和“低 term 长日志”节点互相拒绝，谁都拿不到多数。
- **在哪**：`src/mq/raft/Raftnode.cpp` `on_message` 的 `Requestvote` 分支。
- **谁碰**：3C `test_figure8_unreliable_3c` / `test_reliable_churn_3c`。失败态：`node1 candidate term=21 index=5`、`node2 leader term=2 index=7`（被隔离）、`node3 candidate term=20 index=7`，15s 内无唯一 leader。
- **为什么**：标准 Raft 要求“更高 term 先更新 term、退位，再判断日志新旧”；原实现把两步绑在一起。隔离节点持续超时、term 一路涨，但日志更短；重连后形成 term/日志双分叉，两边各一票。
- **怎么修**：高 term 先无条件 `becomefloower(v->term)`，再按 `(lastLogTerm, lastLogIndex)` 字典序决定是否投票；同 term 分支也统一成字典序。
- **怎么验**：3 条新用例各 3 次、全量 8/8、8×10 soak、旧套件 50/50。
- **教训**：选举正确性不只看“日志够不够新”，更高 term 必须先传播；liveness bug 在稳定网络、日志同构时会被掩盖，churn/分区才会暴露。

## 12. 同 term 投票条件的 && / || 优先级——一任期两票 【已修，见本轮提交】

- **是什么**：写成 `if (A || (B && C) && votefor == -1)`，实际等价于 `A || ((B && C) && votefor == -1)`；当 `A`（candidate 的 lastLogTerm 更高）成立时，**绕过 `votefor == -1`**，同一 term 可以投给第二个 candidate。
- **在哪**：`src/mq/raft/Raftnode.cpp` `Requestvote` 的同 term 分支。
- **谁碰**：churn / 分区下同 term 多个 candidate。3 节点里可能两个 candidate 各拿 2 票，出现同 term 两个 leader。
- **为什么**：C++ 中 `&&` 优先级高于 `||`；意图是 `(votefor == -1) && (A || (B && C))`，实际分组不同。
- **怎么修**：外层先判 `votefor == -1 &&`，或用 `up_to_date` 变量把字典序比较算清楚再与投票条件组合。
- **怎么验**：编译 + 全量 8×10 + 旧套件 ×10；代码审查确认括号分组。
- **教训**：布尔表达式混用 `&&`/`||` 时先算子条件再组合；投票规则宁可不投，不能多投。

## 13. 宿主机磁盘写满——vmdk 写入失败、VM 假死、git 松散对象截断 【环境事故，已恢复】

- **是什么**：Windows 宿主机 `E:` 盘 400GB 用满、剩余 0 字节，VMware 报 `对文件 E:\ubuntu\Ubuntu 64 位-000001-s001.vmdk 的操作失败（磁盘空间不足）`，VM 随即 ping 100% 丢包、SSH 超时；恢复后 `git push` 报 `remote: fatal: early EOF` + `松散对象…已损坏`，`git fsck` 列出 8 个 0 字节 blob。
- **在哪**：宿主机 `E:\`（VM 目录 `E:\ubantu`）；VM 内 `.git/objects`。
- **谁碰**：连续多轮 soak（`test3c_lab` 8×10、旧套件 50 次、各用例 churn 重复跑）之后。VM 内 `/tmp` 只剩 108K，**不是 VM 内部满**，是宿主机虚拟磁盘文件写不进去。
- **为什么**：
  1. soak 每个用例新建一个 `Cluster`，`Cluster.stop()` 只杀进程不删 `logdir`；`soak.py` 也不删自己的输出目录，`/tmp/raftlab-*` / `raft-soak-*` 无限累积（实测 257 个）。
  2. 宿主机 `E:` 满后 VMware 无法扩展快照增量盘，guest 写入失败 → 文件系统报错、kernel 卡在 IO，SSH 无响应。
  3. 同一时刻 git 正在写 object，写到一半无空间，产生 0 字节松散对象；提交看似成功，push 时才暴露。
- **怎么修**：
  - `Cluster.stop()` 末尾 `shutil.rmtree(self.logdir)`，新增 `RAFT_KEEP_LOGS=1` 保留现场；`Cluster` 支持 `RAFT_TMP_DIR` 指定临时根。
  - `soak.py` 每个任务独立 `work_<test>_<seq>/`，通过即删、失败保留并打印路径；启动时只保留最近 3 个 `raft-soak-*`；全绿后删掉整轮输出目录。
  - git 修复：`git reset --mixed HEAD~1` → 删 0 字节对象 → 从工作区重新 `git add` 生成 blob → 重新提交推送。
- **怎么验**：单跑全量 8/8 后 `find /tmp -name 'raftlab-*' | wc -l` = 0；`soak.py --count 2` 输出"全部通过，临时日志已清理"且无残留；故意传错模块名确认失败目录被保留。
- **教训**：测试支架必须自己回收临时目录，别指望 `/tmp` 或重启；虚拟磁盘所在分区要留足余量（快照合并/增盘需要额外空间）；磁盘满时最先坏的是正在写的 git 对象，push 前先 `git fsck`。

---

## 附录：验收守则（环境坑，非代码 BUG）

- **PowerShell→ssh 引号坑**：远端命令含 `()`、`|`、`"` 必炸；一律走"本地写脚本文件 → scp → bash 执行"。
- **起没起来靠日志判定**：server bind 失败只静默退出，验收脚本必须 grep app.log 的"成功启动"，不能只看进程存在。
- **残留 server 占端口**：实验脚本开头 `pkill -f "bin/server"` + bind 失败退出码 1 的表象要学会识别。
- **快照定时器要跟上性能**：负载内 fd 快照必须赶在压测结束前采样，跑得快的服务器会让"1s 后快照"拍到空场（本次 EMFILE 首测误判的根源）。
- **服务器侧 connect 语义**：backlog 未溢出时，客户端 blocking connect 在 SYN 队列即可返回，"connect 成功"≠"server 已 accept"。
- **pkill 自杀案**：`pkill -f` 的模式串若出现在 ssh 命令行里（如 `pkill -f test_client`），会匹配到自己的 bash -c 进程把会话杀掉，表现为命令"无输出"。pkill 只准写在脚本文件内部。
- **海森 bug 与观察成本**：竞态窗口窄到任何观察手段（strace、逐块 memcpy 落盘）都会挪动时序躲开它。取证仪器必须零成本、只在失败分支动手（正常路径一条指令不多加），否则永远抓不到现行。
- **C10K 压测的 ephemeral 端口天花板**：单源 IP 对单目标的连接上限 = `ip_local_port_range` 大小（本机 32768-60999 = 28232 个），5 万连接必撞，失败数精确等于超配额数。免 root 解法：目标 IP 轮换——整段 127.0.0.0/8 都是回环（127.0.0.1~8 ×8 ≈22 万上限），服务端 INADDR_ANY 天然全收。ulimit 也要在连接数上留余量：server 侧=连接数+基础 fd，差一个就 EMFILE 泄洪误拒。

---

## 性能台账（v0.6-graceful-exit-done 基准，回环相对值）

以上所有数字均为回环测量，作**相对值**用于版本对比，不宣称绝对性能。
基准文件：`logs/bench_v0.6-graceful-exit-done.txt`；工具：`src/bench_client.cpp` + `test/bench_run.py`。

| 科目 | 数据 |
|---|---|
| 单连接 ping-pong（1B） | 75K QPS，p50=11µs——纯 RTT/协议开销上限 |
| 并发甜点（10 连接 ping-pong） | ~119K QPS，p99≈0.3ms |
| 流水线吞吐（10 连接 d=10，128B） | 162K QPS，p99≈1.2ms |
| 流水线吞吐峰值（500 连接 d=10，128B） | **199K QPS**，p99 58.5ms（epoll_poll(4) 排队主导） |
| 500 连接 ping-pong（64B） | 129K QPS，p99 8.7ms，P999 16.3ms（backlog 修复前 1078ms） |
| 大包 65535B | ~1.2-2.3K QPS（≈143MB/s 拷贝路径主导），p50 随并发爬升 |
| 正确性长跑 | 10 万条（bench_run 长跑）+ 30 万+ 条（修复后全套 hammer）零丢零重零篡改 |
| 优雅退出 | 空载 2ms / 负载排干 <10ms / deadline 兜底实测 3125ms（修复前 4536ms） |
| EMFILE | fd 打满后 CPU 83% 空转 → 修复后 0.1% |

观察项（转 MQ 期背景观察）：d=10 下 P99 随连接数爬升（epoll_poll(4) 调度）、submit 队列无上限背压、大包 65535 拷贝路径。
