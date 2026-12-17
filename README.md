# cpp-service-infra

用 C++17 从零实现的**服务基础设施 / 消息队列（MQ）与 Raft 共识**练习项目：上半程是一个基于 `epoll` 的多线程网络服务框架（Reactor、连接池、二进制协议、线程池、日志、链路追踪），下半程在其上逐步搭建分段日志存储、分区日志与 Raft 共识节点，并配套单元测试、故障注入测试与压测脚本。

> 说明：本项目是个人学习与工程实践项目，性能数据均为 Linux 回环环境下的**相对值**，仅用于版本间对比，不代表生产环境绝对性能。

## 功能概览

| 模块 | 内容 | 位置 |
|---|---|---|
| 网络层 | `epoll` Reactor、非阻塞 accept、连接对象与连接守卫、连接池、优雅退出（排干 + deadline 兜底） | `include/Epoll.h`、`include/ConnectionPool.h`、`src/Epoll.cpp` |
| 协议层 | 长度前缀二进制消息编解码、请求 ID / 游标、`Donequeue` 完成队列、`test_client` 与 `bench_client` | `include/Message.h`、`src/Message.cpp`、`src/bench_client.cpp` |
| 并发 | 线程池、任务队列、日志、链路追踪基础封装 | `include/ThreadPool.h`、`src/Logger.cpp`、`src/Trace.cpp` |
| 存储 | 分段日志（Segment）、段恢复、Commit Log、分区日志、Posix 文件 IO、zlib 压缩 | `src/mq/io/`、`src/mq/log/`、`src/Segment.cpp` |
| Raft | 选举、日志复制、任期与投票、持久化（hardstate / raftlog）、日志截断与恢复、节点路由、延迟队列与 peer 发送 | `include/mq/raft/`、`src/mq/raft/`、`main.cpp`、`main_router.cpp` |
| 测试 | 单元测试（segment / recovery / partition log / commit log / codec / inbox / peer sender）+ Python 故障注入（churn / unreliable / partition / soak） | `test/`、`test/fault/` |
| 文档 | 13 个真实 BUG 的定位与修复记录、性能台账 | `docs/BUGLOG.md` |

## 目录结构

```text
cpp-service-infra/
├── CMakeLists.txt
├── main.cpp                 # Raft 节点入口：raft_node <id> [nodes]
├── main_router.cpp          # 节点路由入口：raft_router [nodes]
├── include/                 # 头文件（网络、协议、存储、Raft）
├── src/                     # 实现与 bench_client / test_client
├── test/                    # C++ 单元测试与 Python 压测脚本
│   └── fault/               # 故障注入与 Raft 3A/3B/3C 测试
└── docs/BUGLOG.md           # BUG 复盘与性能台账
```

## 环境与构建

- Linux（`epoll`、`unistd.h` 等 POSIX 接口；推荐 Ubuntu + g++ ≥ 9，CMake ≥ 3.10）
- 依赖：`Threads`、`SQLite3`、`ZLIB`、`Python 3`（仅测试脚本）

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j

# 只构建某个目标
cmake --build build --target raft_node raft_router
```

构建产物默认输出到仓库根目录的 `bin/`。

> 注意：`CMakeLists.txt` 中的 `server` 目标引用了本地文件 `9.2main.cpp`（已被 `.gitignore` 忽略，未纳入版本库），克隆后可直接构建 `raft_node`、`raft_router` 及各测试目标；如需构建 `server`，请自行提供入口文件或将其替换为你的服务入口。

## 运行

### Raft 三节点集群（本机回环）

```bash
# 节点 id 为 1..nodes，监听端口为 RAFT_PORT_BASE + id（默认基址 7000）
./bin/raft_router 3 &
RAFT_DATA_DIR=./data ./bin/raft_node 1 3 &
RAFT_DATA_DIR=./data ./bin/raft_node 2 3 &
RAFT_DATA_DIR=./data ./bin/raft_node 3 3 &

# 可选环境变量
#   RAFT_DATA_DIR  非空时启用落盘：<dir>/node<id>/{hardstate,raftlog}
#   RAFT_PORT_BASE 端口基址，便于并行运行多套集群
```

### 测试

```bash
# C++ 单元测试（示例）
./bin/segment_test
./bin/segment_recovery_test
./bin/partition_log_test
./bin/raft_codec_test
./bin/inbox_epoll_test

# 压测 / 长跑脚本
python3 test/bench_run.py
python3 test/c10k_run.py
python3 test/smoke_test.py

# 故障注入与 Raft 测试（需要先构建出 bin/raft_node、bin/raft_router）
python3 test/fault/test3a.py
python3 test/fault/test3b.py
python3 test/fault/test3c.py
python3 test/fault/test_election.py
python3 test/fault/test_partition.py
python3 test/fault/soak.py
```

各脚本的具体参数与用法以脚本内说明为准。

## 性能与稳定性记录

以下数据来自 `docs/BUGLOG.md` 的「性能台账」（v0.6-graceful-exit-done，Linux 回环，**相对值**），工具为 `src/bench_client.cpp` + `test/bench_run.py`：

| 科目 | 结果 |
|---|---|
| 单连接 ping-pong（1B） | 75K QPS，p50 = 11µs |
| 10 连接并发 ping-pong | ~119K QPS，p99 ≈ 0.3ms |
| 10 连接流水线（d=10，128B） | 162K QPS，p99 ≈ 1.2ms |
| 500 连接流水线（d=10，128B） | 199K QPS |
| 500 连接 ping-pong（64B） | 129K QPS（backlog 修复前 p99 达 1078ms） |
| 大包 65535B | ~1.2–2.3K QPS（≈143MB/s） |
| 正确性长跑 | 10 万条（bench_run）+ 30 万+ 条（全套 hammer）零丢、零重、零篡改 |
| 优雅退出 | 空载 2ms / 负载排干 <10ms / deadline 兜底实测 3125ms |
| EMFILE 修复 | fd 打满后 CPU 空转 83% → 0.1% |

### 若干已修复的问题（详见 `docs/BUGLOG.md`）

- **Nagle + 延迟 ACK**：未设 `TCP_NODELAY` 导致流水线尾部卡 40ms，修复后 p99 51.2ms → 0.56ms。
- **listen backlog 溢出 / accept 排空慢 / epoll 事件数组截断 / EMFILE 忙等**：连接风暴下的尾延迟与 fd 打满问题。
- **RequestVote 高 term 不更新**：隔离旧 leader 与新 leader 互相拒绝造成选举死锁。
- **同 term 投票条件优先级错误**：导致一个任期投出两票。
- **Raft 持久化与日志截断、段恢复、提交日志并发安全**等。

## 路线图

- [ ] 为 `server` 入口补齐可公开的 `9.2main.cpp` 或重构入口
- [ ] 补全 README 中的架构图与各测试的目标说明
- [ ] 增加 Raft 日志压缩与快照能力的完整测试
- [ ] 提供 Dockerfile / 一键脚本，降低复现成本

## License

个人学习项目，未声明开源许可证；如引用代码或数据请联系作者。
