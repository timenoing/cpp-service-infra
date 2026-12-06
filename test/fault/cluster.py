#!/usr/bin/env python3
"""Raft 集群测试支架，接口对齐 6.5840 的 config.go。

一个 Cluster 就是一个 router 加 n 个 raft_node 进程。断开用 router 控制帧
（双向丢该节点的所有节点间帧），进程还在；pause/resume 是 SIGSTOP/SIGCONT，
用于模拟进程被冻结。

测试语义说明：
  - 提案（propose）没有回执，start_entry 只能用 status 轮询确认“进了日志”；
  - n_committed 用节点的 apply_index + 盘上 raftlog 统计，等价于官方 applier
    看到的 committed 结果；
  - 因此所有集群默认落盘（RAFT_DATA_DIR），没有纯内存模式。
"""

import atexit
import json
import os
import pathlib
import random
import shutil
import signal
import socket
import struct
import subprocess
import tempfile
import time
import zlib

try:
    import resource
except ImportError:  # Windows 本地静态检查时没有 resource
    resource = None

from raftlog import read_log

# 测试里 1000 轮 churn 会产生大量短连接；默认 soft limit 1024 容易把
# router 的新连接打满。这里在 import 时把 soft limit 抬到 8192，子进程
# （raft_node / raft_router）会继承。hard limit 通常足够大。
if resource is not None and os.environ.get("RAFT_NO_RLIMIT") != "1":
    try:
        _soft, _hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        if _hard == resource.RLIM_INFINITY:
            _want = 8192
        else:
            _want = min(8192, _hard)
        if _soft < _want:
            resource.setrlimit(resource.RLIMIT_NOFILE, (_want, _hard))
    except (ValueError, OSError):
        pass

ROOT = pathlib.Path(__file__).resolve().parents[2]  # test/fault/cluster.py -> 仓库根
BIN = ROOT / "bin"
HOST = "127.0.0.1"
# direct 模式测试客户端专用源地址：节点 1 用 127.0.0.1 时，
# 断它不能把测试客户端也一起断掉。
CLIENT_HOST = "127.0.0.200"
# 并行 soak 时每个 worker 用不同的基址；单跑默认仍是 7000。
ROUTER_PORT = int(os.environ.get("RAFT_PORT_BASE", "7000"))
# 临时数据/日志根目录：默认系统临时目录；跑完自动删。
# RAFT_TMP_DIR 指定根目录（soak 每个任务一个），RAFT_KEEP_LOGS=1 保留现场。
TMP_ROOT = os.environ.get("RAFT_TMP_DIR") or None
KEEP_LOGS = os.environ.get("RAFT_KEEP_LOGS") == "1"

ELECTION_TIMEOUT = 1.0
TEST_TIMEOUT = 120.0

OPCODE_STATUS = 5
OPCODE_PROPOSE = 6

# router 控制帧（to=0 保留）
OP_SET_IMPAIR = 0xF0
OP_DISCONNECT = 0xF1
OP_CONNECT = 0xF2
OP_RESET = 0xF3
OP_STATS = 0xF4
OP_LINK_IMPAIR = 0xF5
OP_RESET_STATS = 0xF6

HARDSTATE_MAGIC = 0x52485354
_SEED_APPLIED = False


def seed_tests(default=None):
    """第一次调用时按 RAFT_TEST_SEED 固定 Python 随机序列。

    一次进程内只生效一次；没设环境变量时使用 default（可为 None）。
    返回值：实际使用的种子，或 None。
    """
    global _SEED_APPLIED
    if _SEED_APPLIED:
        return None
    env = os.environ.get("RAFT_TEST_SEED")
    seed = int(env) if env else default
    if seed is None:
        return None
    random.seed(seed)
    _SEED_APPLIED = True
    return seed


def read_hardstate(path):
    """读 hardstate，返回 (seq, term, vote, commit)，读不到返回 None。

    布局：两个 64 字节槽位（0 / 64），每个槽位
      u32 magic | u32 crc | u64 seq | u64 term | u64 vote | u64 commit
    crc 覆盖 +8..+40 共 32 字节。取 seq 较大的有效槽位。
    """
    try:
        with open(path, "rb") as f:
            data = f.read()
    except OSError:
        return None
    best = None
    for off in (0, 64):
        if len(data) < off + 40:
            continue
        magic, crc = struct.unpack(">II", data[off:off + 8])
        if magic != HARDSTATE_MAGIC:
            continue
        body = data[off + 8:off + 40]
        if (zlib.crc32(body) & 0xFFFFFFFF) != crc:
            continue
        seq, term, vote, commit = struct.unpack(">QQQQ", body)
        if best is None or seq > best[0]:
            best = (seq, term, vote, commit)
    return best


def _read_log_retry(path, timeout=0.5):
    """读 raftlog，容忍正在写的半帧；超时返回 None。"""
    deadline = time.time() + timeout
    while True:
        try:
            return read_log(str(path))
        except (AssertionError, OSError):
            if time.time() >= deadline:
                return None
            time.sleep(0.01)


def check_logdir(logdir, n=None):
    """全局安全性校验，返回问题列表；空列表表示通过。

    检查项：
      1. 已提交前缀一致：任何节点 commit >= i，则所有 commit >= i 的节点
         在 index i 上的 (term, msg) 必须一致，且该条必须已落盘；
      2. 同一 term 的首条日志必须相同：同一 term 只可能有一个 leader，
         它在该 term 写的第一条日志在所有节点上必须是同一条。
    """
    logdir = pathlib.Path(logdir)
    data = logdir / "data"
    if n is None:
        ids = []
        for d in data.glob("node*"):
            try:
                ids.append(int(d.name[4:]))
            except ValueError:
                pass
        n = max(ids) if ids else 0

    problems = []
    logs = {}
    commits = {}
    for i in range(1, n + 1):
        root = data / ("node%d" % i)
        hs = read_hardstate(root / "hardstate")
        if hs is not None:
            commits[i] = hs[3]
        logs[i] = _read_log_retry(root / "raftlog")

    # 1a. 已提交但盘上没有
    for i, c in commits.items():
        ents = logs.get(i)
        if ents is None:
            if c > 0:
                problems.append(
                    "node%d: hardstate commit=%d 但 raftlog 读不出来" % (i, c))
            continue
        if len(ents) < c:
            problems.append(
                "node%d: 已提交到 %d，盘上只有 %d 条" % (i, c, len(ents)))

    # 1b. 已提交 index 的值必须一致
    #
    # 规则要严于“只看 commit >= i 的节点”：只要某个节点在 i 上是已提交状态，
    # 其它节点只要盘上有第 i 条，就必须是同一条。落后的节点（日志还没到 i）
    # 允许缺失；但“有第 i 条却不一样”说明它已经走到了一个不含已提交值的
    # 分支上，之后一旦提交就是状态机安全错误（历史上的 conflict below
    # commit 就是这种现场）。
    ref = {}
    for i, c in commits.items():
        ents = logs.get(i) or []
        for idx, term, msg in ents[:c]:
            cur = ref.get(idx)
            if cur is None:
                ref[idx] = (term, msg, i)
            elif cur[0] != term or cur[1] != msg:
                problems.append(
                    "index %d 已提交值不一致: node%d=(term %d, %r) "
                    "node%d=(term %d, %r)"
                    % (idx, cur[2], cur[0], cur[1], i, term, msg))
    for idx, (term, msg, owner) in sorted(ref.items()):
        holders = [
            (e[-1][1], e[-1][0])
            for e in logs.values()
            if e and len(e) >= idx
            and (e[idx - 1][1], e[idx - 1][2]) == (term, msg)
        ]
        for i, ents in logs.items():
            if not ents or len(ents) < idx:
                continue
            t2, m2 = ents[idx - 1][1], ents[idx - 1][2]
            if (t2, m2) == (term, msg):
                continue
            # 两边都提交了：确定的分叉，直接报
            if commits.get(i, 0) >= idx:
                problems.append(
                    "index %d 已被 node%d 提交为 (term %d, %r)，"
                    "node%d 也提交了 (term %d, %r)"
                    % (idx, owner, term, msg, i, t2, m2))
                continue
            # 单纯“落后的旧尾巴”是合法的：节点在 index 之后没有任何更高
            # term 的日志，重连后会被截断。只有当它已经走到过 committed
            # term 或更高的分支上（后面的日志 term >= 已提交 term），才说明
            # 存在一个不包含已提交日志的 leader 谱系，属于安全性错误。
            later = any(t >= term for _, t, _ in ents[idx:])
            if not (t2 > term or later):
                continue
            # 再确认这条冲突分支“还能赢”：如果它的最后一条比所有持有
            # 已提交值的节点都旧，它拿不到多数票，只会被截断，不算分叉。
            cand_last = (ents[-1][1], ents[-1][0])
            if holders and cand_last < min(holders):
                continue
            problems.append(
                "index %d 已被 node%d 提交为 (term %d, %r)，"
                "node%d 却是 (term %d, %r)"
                % (idx, owner, term, msg, i, t2, m2))

    # 2. 同一 term 首条日志一致
    first = {}
    for i, ents in logs.items():
        if not ents:
            continue
        seen = set()
        for idx, term, msg in ents:
            if term == 0 or term in seen:
                continue
            seen.add(term)
            cur = first.get(term)
            if cur is None:
                first[term] = (idx, msg, i)
            elif cur[0] != idx or cur[1] != msg:
                problems.append(
                    "term %d 首条日志不一致: node%d=(idx %d, %r) "
                    "node%d=(idx %d, %r)"
                    % (term, cur[2], cur[0], cur[1], i, idx, msg))

    return problems


class ClusterError(RuntimeError):
    pass


def encode_cmd(data):
    """把测试命令统一成 bytes。"""
    if isinstance(data, bytes):
        return data
    if isinstance(data, str):
        return data.encode()
    return str(data).encode()


def wait_until(pred, timeout, step=0.05):
    """轮询 pred，超时返回 False。"""
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if pred():
                return True
        except Exception:
            pass
        time.sleep(step)
    return False


def _connect(host, port, timeout, source=None):
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        s.settimeout(timeout)
        if source:
            s.bind((source, 0))
        s.connect((host, port))
    except OSError:
        s.close()
        raise
    return s


def propose(port, data, timeout=1.0, host=HOST, source=None):
    """发一条 Propose。leader 不回包，发完就关。"""
    data = encode_cmd(data)
    body = struct.pack(">II", 0, 0) + bytes([OPCODE_PROPOSE]) + data
    with _connect(host, port, timeout, source) as s:
        s.sendall(struct.pack(">I", len(body)) + body)


def _recv_exact(sock, n):
    buf = b""
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise EOFError("connection closed")
        buf += chunk
    return buf


def query(port, timeout=0.15, host=HOST, source=None):
    """查一个节点的 status_json，查不到返回 None。"""
    try:
        with _connect(host, port, timeout, source) as s:
            s.settimeout(timeout)
            body = struct.pack(">II", 0, 0) + bytes([OPCODE_STATUS])
            s.sendall(struct.pack(">I", len(body)) + body)
            size = struct.unpack(">I", _recv_exact(s, 4))[0]
            if size == 0 or size > (1 << 20):
                return None
            return json.loads(_recv_exact(s, size).decode())
    except (OSError, EOFError, ValueError):
        return None


class Cluster:
    def __init__(self, n=3, timeout=TEST_TIMEOUT, mode=None):
        self.n = n
        self.timeout = timeout
        self.mode = mode or os.environ.get("RAFT_MODE", "router")
        if self.mode not in ("direct", "router"):
            raise ClusterError("bad RAFT_MODE=%s" % self.mode)
        self.procs = {}
        self.files = {}
        self.paused = set()
        self.net_down = set()
        self.router = None
        self.router_file = None
        self._iptables_rules = set()
        self.logdir = pathlib.Path(
            tempfile.mkdtemp(prefix="raftlab-", dir=TMP_ROOT))
        seed_env = os.environ.get("RAFT_TEST_SEED")
        if seed_env:
            seed_tests()
            self.seed = int(seed_env)
        else:
            self.seed = random.randrange(1, 1 << 31)
        self.env = dict(os.environ,
                        RAFT_DATA_DIR=str(self.logdir / "data"),
                        RAFT_MODE=self.mode,
                        RAFT_ROUTER_SEED=str(self.seed),
                        RAFT_PORT_BASE=str(ROUTER_PORT))
        self._closed = False
        self._safety_checked = False
        self.start_time = time.time()
        self.t0 = self.start_time
        self.rpc0 = 0
        self.bytes0 = 0
        atexit.register(self.stop)

    # ---------- 生命周期 ----------

    def _node_host(self, i):
        if self.mode == "direct":
            return "127.0.0.%d" % i
        return HOST

    def _port_busy(self, port, host=HOST):
        with socket.socket() as s:
            s.settimeout(0.1)
            return s.connect_ex((host, port)) == 0

    def start(self, timeout=10.0):
        if self.mode == "router":
            busy = [p for p in range(ROUTER_PORT, ROUTER_PORT + self.n + 1)
                    if self._port_busy(p)]
        else:
            busy = [i for i in range(1, self.n + 1)
                    if self._port_busy(ROUTER_PORT + i, self._node_host(i))]
        if busy:
            raise ClusterError(
                "ports already in use: %s，先清掉旧进程" % busy)

        if self.mode == "router":
            self.router_file = open(self.logdir / "router.log", "ab",
                                    buffering=0)
            self.router = subprocess.Popen(
                [str(BIN / "raft_router"), str(self.n)],
                stdout=self.router_file, stderr=subprocess.STDOUT,
                env=self.env)
        for i in range(1, self.n + 1):
            self._spawn(i)

        deadline = time.time() + timeout
        while time.time() < deadline:
            if self.router and self.router.poll() is not None:
                raise ClusterError(
                    "router exited early, logs in %s" % self.logdir)
            if all(self.status(i) for i in range(1, self.n + 1)):
                return self
            time.sleep(0.05)
        raise ClusterError("cluster not ready in %.1fs, logs in %s"
                           % (timeout, self.logdir))

    def _spawn(self, i):
        f = open(self.logdir / ("node%d.log" % i), "ab", buffering=0)
        self.files[i] = f
        env = dict(self.env, RAFT_BIND_IP=self._node_host(i))
        self.procs[i] = subprocess.Popen(
            [str(BIN / "raft_node"), str(i), str(self.n)],
            stdout=f, stderr=subprocess.STDOUT, env=env)

    def stop(self):
        if self._closed:
            return
        self._closed = True

        # 先 CONT：被 STOP 的进程收到 TERM 只会挂起，永远不退
        for i in list(self.procs):
            self._send(i, signal.SIGCONT)
        for p in self.procs.values():
            try:
                p.terminate()
            except OSError:
                pass
        if self.router:
            try:
                self.router.terminate()
            except OSError:
                pass

        deadline = time.time() + 5.0
        waitable = list(self.procs.values())
        if self.router:
            waitable.append(self.router)
        for p in waitable:
            try:
                p.wait(timeout=max(0.0, deadline - time.time()))
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()

        for f in list(self.files.values()) + ([self.router_file] if self.router_file else []):
            f.close()
        self._clear_iptables()
        self.procs.clear()
        self.files.clear()
        self.paused.clear()
        self.net_down.clear()
        self.router = None
        self.router_file = None

        # 不保留现场就删掉临时目录，否则每跑一个用例都留一份日志。
        if not KEEP_LOGS:
            shutil.rmtree(self.logdir, ignore_errors=True)

    def logs(self):
        return str(self.logdir)

    # ---------- 断开 / 恢复 ----------

    def _send(self, i, sig):
        p = self.procs.get(i)
        if not p:
            return
        try:
            os.kill(p.pid, sig)
        except ProcessLookupError:
            pass

    def pause(self, i):
        if i in self.paused:
            return
        self._send(i, signal.SIGSTOP)
        self.paused.add(i)

    def resume(self, i):
        if i not in self.paused:
            return
        self._send(i, signal.SIGCONT)
        self.paused.discard(i)

    # ---------- 网络故障（router 控制帧） ----------

    def _request(self, op, body=b"", timeout=1.0):
        """给 router 发一条控制帧，返回响应 body（无响应返回 None）。"""
        payload = struct.pack(">II", 0, 0) + bytes([op]) + body
        with socket.create_connection((HOST, ROUTER_PORT), timeout=timeout) as s:
            s.settimeout(timeout)
            s.sendall(struct.pack(">I", len(payload)) + payload)
            size = struct.unpack(">I", _recv_exact(s, 4))[0]
            if size == 0:
                return None
            if size > (1 << 20):
                raise ClusterError("router response too large: %d" % size)
            return _recv_exact(s, size)

    def _control(self, op, body=b""):
        """给 router 发一条控制帧，读到 ack 再返回。"""
        try:
            self._request(op, body)
        except (OSError, EOFError):
            pass

    def set_impairment(self, drop=0.0, delay_ms=0):
        """drop 是 0..1 的浮点；router 里存 0..1000 的 permille。"""
        if self.mode == "direct":
            raise ClusterError(
                "direct 模式暂不支持概率丢包/延迟；请用 RAFT_MODE=router")
        if not 0.0 <= drop <= 1.0:
            raise ValueError("drop 必须在 0..1")
        self._control(OP_SET_IMPAIR,
                      struct.pack(">II", int(round(drop * 1000)), int(delay_ms)))

    def set_link_impair(self, from_id, to_id, drop=0.0, delay_ms=0):
        """只改一条有向链路。drop 是 0..1；delay_ms 是延迟上限。"""
        if self.mode == "direct":
            raise ClusterError("direct 模式没有 router 链路控制")
        if not 0.0 <= drop <= 1.0:
            raise ValueError("drop 必须在 0..1")
        self._control(OP_LINK_IMPAIR,
                      struct.pack(">IIII", from_id, to_id,
                                  int(round(drop * 1000)), int(delay_ms)))

    def disconnect_link(self, a, b):
        """双向断开 a<->b，但不动节点级 disabled 位。"""
        self.set_link_impair(a, b, 1.0, 0)
        self.set_link_impair(b, a, 1.0, 0)

    def connect_link(self, a, b):
        self.set_link_impair(a, b, 0.0, 0)
        self.set_link_impair(b, a, 0.0, 0)

    def reset_router_stats(self):
        """清零 router 计数器并重播种 RNG（0xF6）。"""
        self._control(OP_RESET_STATS)

    def _iptables_apply(self, add, chain, rule):
        key = (chain, tuple(rule))
        if add and key in self._iptables_rules:
            return
        if not add and key not in self._iptables_rules:
            return
        cmd = ["sudo", "-n", "iptables", "-I" if add else "-D", chain] + rule
        proc = subprocess.run(cmd, capture_output=True, text=True)
        if proc.returncode != 0:
            raise ClusterError(
                "iptables failed: %s\n%s" % (" ".join(cmd), proc.stderr))
        if add:
            self._iptables_rules.add(key)
        else:
            self._iptables_rules.discard(key)

    def _direct_block(self, i, block):
        # 只切节点间链路，保留客户端（CLIENT_HOST）到节点的访问：
        # 隔离 i 时，封所有 j<->i 的节点流量，不动 127.0.0.200。
        a = self._node_host(i)
        for j in range(1, self.n + 1):
            if j == i:
                continue
            b = self._node_host(j)
            self._iptables_apply(
                block, "INPUT", ["-s", b, "-d", a, "-j", "DROP"])
            self._iptables_apply(
                block, "OUTPUT", ["-s", a, "-d", b, "-j", "DROP"])

    def _clear_iptables(self):
        for chain, rule in list(self._iptables_rules):
            try:
                self._iptables_apply(False, chain, list(rule))
            except ClusterError:
                pass

    def disconnect(self, i):
        """断网：router 模式走控制帧；direct 模式用 iptables 封端口。"""
        if self.mode == "direct":
            self._direct_block(i, True)
        else:
            self._control(OP_DISCONNECT, struct.pack(">I", i))
        self.net_down.add(i)

    def connect(self, i):
        if self.mode == "direct":
            self._direct_block(i, False)
        else:
            self._control(OP_CONNECT, struct.pack(">I", i))
        self.net_down.discard(i)

    def disconnect_all(self):
        for i in range(1, self.n + 1):
            self.disconnect(i)

    def connect_all(self):
        for i in range(1, self.n + 1):
            self.connect(i)

    def reset_network(self):
        if self.mode == "direct":
            self._clear_iptables()
        else:
            self._control(OP_RESET)
        self.net_down.clear()

    # ---------- router 统计 ----------

    def stats(self):
        raw = self._request(OP_STATS)
        if raw is None:
            raise ClusterError(
                "router stats unavailable；请确认 raft_router 已重新编译")
        return json.loads(raw.decode())

    def rpc_total(self):
        if self.mode == "direct":
            return sum(
                int((self.status(i) or {}).get("rpc_sent", 0))
                for i in range(1, self.n + 1))
        return int(self.stats()["rpc"])

    def bytes_total(self):
        if self.mode == "direct":
            return sum(
                int((self.status(i) or {}).get("bytes_sent", 0))
                for i in range(1, self.n + 1))
        return int(self.stats()["bytes"])

    def rpc_count(self, i):
        if self.mode == "direct":
            return 0
        return int(self.stats()["by_to"][i])

    # ---------- 提案 / 进程级故障 ----------

    def _client_source(self):
        return CLIENT_HOST if self.mode == "direct" else None

    def propose(self, i, data):
        propose(ROUTER_PORT + i, data, host=self._node_host(i),
                source=self._client_source())

    def propose_ordered(self, i, data, timeout=2.0):
        """发一条并等它真的进了日志，再返回。

        propose 是发完就关、没有回执的；Epoll 用线程池处理连接，
        多条提案的追加顺序本身就不保证。需要在日志里断言顺序的用例
        用这个：上一条确认落进 Logs 之后再发下一条。
        """
        before = (self.status(i) or {}).get("last_log_index")
        if before is None:
            raise ClusterError("node %d 不可达，无法提案" % i)
        self.propose(i, data)
        if not wait_until(
                lambda: (self.status(i) or {}).get("last_log_index", -1) > before,
                timeout):
            raise ClusterError("node %d 没接收提案 %r" % (i, data))

    def start_entry(self, i, data, timeout=2.0):
        """发一条提案并轮询确认它进了 Logs；返回 (index, term, ok)。

        注意：并发提案时这里只能看到“至少多了一条”，精确 index 用
        start_entry_strict。
        """
        before = self.status(i)
        if not before or before.get("role") != "leader":
            return (0, 0, False)
        base = before["last_log_index"]
        self.propose(i, data)

        def accepted():
            st = self.status(i)
            return (st is not None and st.get("role") == "leader"
                    and st.get("last_log_index", -1) > base)

        if not wait_until(accepted, timeout):
            return (0, 0, False)
        st = self.status(i) or {}
        return (st.get("last_log_index", 0), st.get("last_log_term", 0), True)

    def start_entry_strict(self, i, data, timeout=2.0):
        """向指定 leader 提案，返回 (index, term, ok)。

        不要求“恰好 base+1”：并发/重试时 index 可能往后挪，直接在盘上
        找到这条命令第一次出现的位置更稳，也能避免重复提案。
        """
        before = self.status(i)
        if not before or before.get("role") != "leader":
            return (0, 0, False)
        base = before["last_log_index"]
        self.propose(i, data)

        if not wait_until(
                lambda: (self.status(i) or {}).get("last_log_index", -1)
                >= base + 1, timeout):
            return (0, 0, False)

        target = encode_cmd(data)
        deadline = time.time() + 0.5
        while time.time() < deadline:
            try:
                entries = self.log_entries(i, timeout=0.05)
            except (AssertionError, OSError):
                entries = []
            for index, term, msg in entries[base:]:
                if msg == target:
                    return (index, term, True)
            time.sleep(0.01)
        return (0, 0, False)

    def wait_committed(self, i, index, timeout=5.0):
        return wait_until(
            lambda: (self.status(i) or {}).get("commit_index", -1) >= index,
            timeout)

    def one(self, data, servers=None, retries=8, timeout=3.0):
        """官方 cfg.one 的简化版：找 leader、发提案、确认提交，失败重试。

        servers 不为 None 时，等至少 servers 个节点 apply 到该条；否则只等
        leader 的 commit_index。
        """
        data = encode_cmd(data)
        for _ in range(retries):
            try:
                lead = self.check_one_leader(timeout)
            except AssertionError:
                time.sleep(0.1)
                continue
            idx, term, ok = self.start_entry_strict(lead, data, timeout)
            if not ok:
                time.sleep(0.1)
                continue
            if servers is None:
                if self.wait_committed(lead, idx, timeout):
                    return idx
            elif self.wait_value(idx, servers, data, timeout=timeout):
                return idx
            time.sleep(0.1)
        raise AssertionError("提案没提交: %r" % (data,))

    def one_strict(self, data, servers, retry=True, timeout=10.0):
        """对应官方 cfg.one：返回精确 index，并确认至少 servers 个节点 apply。"""
        data = encode_cmd(data)
        deadline = time.time() + timeout
        while True:
            try:
                lead = self.check_one_leader(2.0)
            except AssertionError:
                lead = None

            if lead is not None:
                idx, term, ok = self.start_entry_strict(lead, data, 2.0)
                if ok and self.wait_value(idx, servers, data, timeout=5.0):
                    return idx
            if not retry or time.time() >= deadline:
                raise AssertionError(
                    "one(%r) failed to reach agreement, state=%s, logs=%s"
                    % (data, self.sample(), self.logdir))
            time.sleep(0.05)

    def log_path(self, i):
        return self.logdir / "data" / ("node%d" % i) / "raftlog"

    def log_entries(self, i, timeout=0.5):
        """读盘上 raftlog，失败重试；返回 [(index, term, msg)]。"""
        deadline = time.time() + timeout
        last = None
        while True:
            try:
                return read_log(self.log_path(i))
            except (AssertionError, OSError) as e:
                last = e
                if time.time() >= deadline:
                    raise
                time.sleep(0.01)

    def log_size(self):
        size = 0
        for i in range(1, self.n + 1):
            try:
                size = max(size, os.path.getsize(self.log_path(i)))
            except OSError:
                pass
        return size

    def n_committed(self, index):
        """返回 (count, cmd)：多少个节点已 apply 到 index，且值是什么。

        这里用 status.apply_index 判断“已 apply”，用盘上 raftlog 取命令值。
        两个节点在同一 index 有不同值会直接报错（Raft 安全性被破坏）。
        """
        cmd = None
        count = 0
        for i in range(1, self.n + 1):
            st = self.status(i)
            if not st or st.get("apply_index", -1) < index:
                continue
            try:
                entries = self.log_entries(i, timeout=0.05)
            except (AssertionError, OSError):
                continue
            if len(entries) < index:
                continue
            m = entries[index - 1][2]
            if cmd is None:
                cmd = m
            elif m != cmd:
                raise AssertionError(
                    "committed values do not match: index %d, %r != %r, "
                    "state=%s, logs=%s"
                    % (index, cmd, m, self.sample(), self.logdir))
            count += 1
        return count, cmd

    def wait(self, index, n, start_term=-1, timeout=10.0):
        """等至少 n 个节点 apply 到 index；term 变化则返回 -1。"""
        deadline = time.time() + timeout
        while time.time() < deadline:
            cnt, cmd = self.n_committed(index)
            if cnt >= n:
                return cmd
            if start_term > -1:
                for i in range(1, self.n + 1):
                    st = self.status(i)
                    if st and st.get("term", -1) > start_term:
                        return -1
            time.sleep(0.02)
        cnt, cmd = self.n_committed(index)
        if cnt >= n:
            return cmd
        raise AssertionError(
            "only %d decided for index %d; wanted %d, state=%s, logs=%s"
            % (cnt, index, n, self.sample(), self.logdir))

    def wait_value(self, index, n, data, timeout=10.0):
        """等至少 n 个节点 apply 到 index，且值等于 data。

        与 wait() 不同，这里不因为“被隔离节点的 term 上涨”而提前返回 -1；
        官方 cfg.one 也是只看目标 index 是否已经 committed。
        """
        data = encode_cmd(data)
        deadline = time.time() + timeout
        while time.time() < deadline:
            cnt, cmd = self.n_committed(index)
            if cnt >= n:
                return cmd == data
            time.sleep(0.02)
        cnt, cmd = self.n_committed(index)
        return cnt >= n and cmd == data

    def wait_applied(self, index, n, timeout=10.0):
        return self.wait(index, n, -1, timeout) != -1

    def crash1(self, i):
        self.kill9(i)

    def start1(self, i, timeout=10.0):
        self.restart(i, timeout)

    def kill9(self, i):
        """SIGKILL，不给收尾机会。"""
        p = self.procs.pop(i, None)
        f = self.files.pop(i, None)
        if p is not None:
            p.kill()
            p.wait(timeout=5)
        if f:
            f.close()
        self.paused.discard(i)

    def restart(self, i, timeout=10.0):
        if i in self.procs:
            self.kill9(i)
        self._spawn(i)
        if not wait_until(lambda: self.status(i) is not None, timeout):
            raise ClusterError("node %d 重启后不可用, logs=%s"
                               % (i, self.logdir))

    # ---------- 观察 ----------

    def status(self, i, timeout=0.15):
        return query(ROUTER_PORT + i, timeout, host=self._node_host(i),
                     source=self._client_source())

    def sample(self):
        out = {}
        for i in range(1, self.n + 1):
            out[i] = query(ROUTER_PORT + i,
                           0.05 if i in self.paused else 0.15,
                           host=self._node_host(i),
                           source=self._client_source())
        return out

    def leader(self, timeout=2.0):
        """等到恰好一个 leader，返回 (id, term)；等不到返回 None。"""
        deadline = time.time() + timeout
        while time.time() < deadline:
            state = self.sample()
            leaders = {i: s for i, s in state.items()
                       if s and i not in self.net_down
                       and i not in self.paused
                       and s.get("role") == "leader"}
            by_term = {}
            for i, s in leaders.items():
                by_term.setdefault(s["term"], []).append(i)
            for term, ids in by_term.items():
                if len(ids) > 1:
                    raise AssertionError(
                        "term %d 出现多个 leader %s, state=%s, logs=%s"
                        % (term, ids, state, self.logdir))
            if len(leaders) == 1:
                i, s = next(iter(leaders.items()))
                return i, s["term"]
            time.sleep(0.05)
        return None

    def check_one_leader(self, timeout=2.0):
        res = self.leader(timeout)
        if res is None:
            raise AssertionError(
                "%.1fs 内没有唯一的 leader, state=%s, logs=%s"
                % (timeout, self.sample(), self.logdir))
        return res[0]

    def check_no_leader(self, duration=1.2):
        deadline = time.time() + duration
        while time.time() < deadline:
            state = self.sample()
            leaders = [i for i, s in state.items()
                       if s and i not in self.net_down
                       and i not in self.paused
                       and s.get("role") == "leader"]
            if leaders:
                raise AssertionError(
                    "可达节点里不该有 leader，却有 %s, state=%s, logs=%s"
                    % (leaders, state, self.logdir))
            time.sleep(0.05)

    def check_terms(self):
        """所有可达节点的 term 必须一致，返回该 term。"""
        state = self.sample()
        terms = {}
        for i, s in state.items():
            if not s or i in self.net_down or i in self.paused:
                continue
            terms.setdefault(s["term"], []).append(i)
        if len(terms) > 1:
            raise AssertionError(
                "servers disagree on term: %s, state=%s, logs=%s"
                % (terms, state, self.logdir))
        return next(iter(terms)) if terms else None

    def check_terms_stable(self, seconds=1.0):
        """所有可达节点的 term 在 seconds 内不许变，返回起始快照。"""
        start = {i: s for i, s in self.sample().items()
                 if s and i not in self.net_down and i not in self.paused}
        reference = {i: s["term"] for i, s in start.items()}
        deadline = time.time() + seconds
        while time.time() < deadline:
            time.sleep(0.05)
            state = self.sample()
            for i, s in state.items():
                if (not s) or i in self.net_down or i in self.paused:
                    continue
                if i in reference and s["term"] != reference[i]:
                    raise AssertionError(
                        "node %d 的 term 无故从 %d 变到 %d, state=%s, logs=%s"
                        % (i, reference[i], s["term"], state, self.logdir))
                reference.setdefault(i, s["term"])
        return reference

    # ---------- begin / end ----------

    def check_safety(self):
        """全局安全性校验：已提交前缀一致 + 同 term 首条日志一致。"""
        if getattr(self, "_safety_checked", False):
            return
        self._safety_checked = True
        if os.environ.get("RAFT_SAFETY_OFF") == "1":
            return
        problems = check_logdir(self.logdir, self.n)
        if problems:
            raise AssertionError(
                "安全性校验失败 (%d 项):\n  %s\nlogs=%s"
                % (len(problems), "\n  ".join(problems[:20]), self.logdir))

    def begin(self, description):
        print("%s ... [seed=%d]" % (description, self.seed), flush=True)
        self.t0 = time.time()
        try:
            self.rpc0 = self.rpc_total()
            self.bytes0 = self.bytes_total()
        except ClusterError:
            self.rpc0 = 0
            self.bytes0 = 0

    def check_timeout(self):
        if time.time() - self.start_time > self.timeout:
            raise AssertionError(
                "test took longer than %d seconds" % int(self.timeout))

    def end(self):
        self.check_timeout()
        self.check_safety()
        elapsed = time.time() - self.t0
        try:
            nrpc = self.rpc_total() - self.rpc0
            nbytes = self.bytes_total() - self.bytes0
        except ClusterError:
            nrpc = 0
            nbytes = 0
        print("  ... Passed -- %4.1f  %d %5d %7d"
              % (elapsed, self.n, nrpc, nbytes), flush=True)


def _main():
    import argparse
    ap = argparse.ArgumentParser(description="离线校验一个 raftlab 日志目录")
    ap.add_argument("logdir")
    ap.add_argument("--nodes", type=int, default=None)
    args = ap.parse_args()
    problems = check_logdir(args.logdir, args.nodes)
    if problems:
        print("SAFETY FAIL: %d problem(s), logs=%s"
              % (len(problems), args.logdir))
        for p in problems[:50]:
            print("  " + p)
        return 2
    print("safety ok: %s" % args.logdir)
    return 0


if __name__ == "__main__":
    raise SystemExit(_main())
