#!/usr/bin/env python3
"""raft_router P0 回归：seed 复现、控制帧校验、按链路注入、队列满。

这个测试不启动 raft_node，只启动 raft_router 和 3 个假节点：
假节点收帧、记下来、回 4 字节 0 ACK；这样 router 的 PeerSender 不会卡住。
"""

import json
import os
import pathlib
import socket
import struct
import subprocess
import tempfile
import threading
import time
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[2]
BIN = ROOT / "bin"
HOST = "127.0.0.1"

OP_STATS = 0xF4
OP_LINK_IMPAIR = 0xF5
OP_RESET_STATS = 0xF6


def recv_exact(sock, n):
    buf = b""
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise EOFError("connection closed")
        buf += chunk
    return buf


def wait_until(pred, timeout, step=0.01):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if pred():
                return True
        except (OSError, ValueError):
            pass
        time.sleep(step)
    return False


class FakeNode(threading.Thread):
    """只做两件事：收完整帧、回 4 字节 0。"""

    def __init__(self, port):
        super().__init__(daemon=True)
        self.port = port
        self.received = []
        self.stopping = False
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind((HOST, port))
        self.sock.listen(8)
        self.sock.settimeout(0.2)

    def run(self):
        while not self.stopping:
            try:
                conn, _ = self.sock.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            threading.Thread(target=self._serve, args=(conn,), daemon=True).start()

    def _serve(self, conn):
        conn.settimeout(0.2)
        buf = b""
        try:
            while not self.stopping:
                try:
                    chunk = conn.recv(4096)
                except socket.timeout:
                    continue
                if not chunk:
                    return
                buf += chunk
                while len(buf) >= 4:
                    n = struct.unpack(">I", buf[:4])[0]
                    if len(buf) < 4 + n:
                        break
                    payload = buf[4:4 + n]
                    buf = buf[4 + n:]
                    self.received.append(payload)
                    conn.sendall(struct.pack(">I", 0))
        except OSError:
            pass
        finally:
            try:
                conn.close()
            except OSError:
                pass

    def stop(self):
        self.stopping = True
        try:
            self.sock.close()
        except OSError:
            pass
        self.join(timeout=2)


class RouterHarness:
    def __init__(self, seed=1, max_delayed=8192, base=None, n=3):
        self.n = n
        self.base = base or alloc_base()
        self.logdir = pathlib.Path(tempfile.mkdtemp(prefix="router-test-"))
        self.nodes = {
            i: FakeNode(self.base + i) for i in range(1, n + 1)
        }
        for node in self.nodes.values():
            node.start()

        env = dict(os.environ,
                   RAFT_PORT_BASE=str(self.base),
                   RAFT_ROUTER_SEED=str(seed),
                   RAFT_ROUTER_MAX_DELAYED=str(max_delayed))
        self.log = open(self.logdir / "router.log", "wb", buffering=0)
        self.router = subprocess.Popen(
            [str(BIN / "raft_router"), str(n)],
            stdout=self.log, stderr=subprocess.STDOUT, env=env)
        if not wait_until(lambda: self._try_stats() is not None, 3.0):
            raise RuntimeError("raft_router 没起来，日志 %s" % self.logdir)

    def _try_stats(self):
        try:
            raw = self._request(OP_STATS)
            return json.loads(raw.decode()) if raw else None
        except (OSError, EOFError, ValueError):
            return None

    def _request(self, op, body=b""):
        payload = struct.pack(">II", 0, 0) + bytes([op]) + body
        with socket.create_connection((HOST, self.base), timeout=1.0) as s:
            s.settimeout(1.0)
            s.sendall(struct.pack(">I", len(payload)) + payload)
            size = struct.unpack(">I", recv_exact(s, 4))[0]
            if size == 0:
                return None
            if size > (1 << 20):
                raise ValueError("response too large")
            return recv_exact(s, size)

    def _raw(self, payload):
        """发任意 payload（自己已含 length 前缀之外的内容），读 4 字节回执。"""
        with socket.create_connection((HOST, self.base), timeout=1.0) as s:
            s.settimeout(1.0)
            s.sendall(struct.pack(">I", len(payload)) + payload)
            try:
                _ = recv_exact(s, 4)
            except (OSError, EOFError):
                pass

    def stats(self):
        raw = self._request(OP_STATS)
        if raw is None:
            raise RuntimeError("router stats unavailable")
        return json.loads(raw.decode())

    def wait_stats(self, pred, timeout=2.0):
        last = None

        def ok():
            nonlocal last
            last = self.stats()
            return pred(last)

        if not wait_until(ok, timeout):
            raise AssertionError("stats 条件未满足: %s" % (last,))
        return last

    def set_impairment(self, drop=0.0, delay_ms=0):
        self._request(0xF0, struct.pack(">II", int(round(drop * 1000)),
                                        int(delay_ms)))

    def set_link_impair(self, from_id, to_id, drop=0.0, delay_ms=0):
        self._request(OP_LINK_IMPAIR,
                      struct.pack(">IIII", from_id, to_id,
                                  int(round(drop * 1000)), int(delay_ms)))

    def reset_stats(self):
        self._request(OP_RESET_STATS)

    def send_data(self, to, frm, opcode=1, body=b""):
        payload = struct.pack(">II", to, frm) + bytes([opcode]) + body
        self._raw(payload)

    def stop(self):
        if self.router.poll() is None:
            self.router.terminate()
            try:
                self.router.wait(timeout=3)
            except subprocess.TimeoutExpired:
                self.router.kill()
                self.router.wait()
        self.log.close()
        for node in self.nodes.values():
            node.stop()


_BASE_LOCK = threading.Lock()
_NEXT_BASE = 7800


def alloc_base():
    global _NEXT_BASE
    with _BASE_LOCK:
        base = _NEXT_BASE
        _NEXT_BASE += 10
        return base


class RouterP0(unittest.TestCase):
    def test_seed_is_reproducible(self):
        def run(seed, base):
            h = RouterHarness(seed=seed, base=base)
            try:
                h.set_impairment(drop=0.5, delay_ms=0)
                for i in range(200):
                    h.send_data(to=1, frm=2, opcode=1, body=b"x")
                    h.wait_stats(lambda s: s["received"] >= i + 1)
                return h.stats()
            finally:
                h.stop()

        a = run(42, alloc_base())
        b = run(42, alloc_base())
        self.assertEqual(a["decision_hash"], b["decision_hash"],
                         "同 seed 两次 decision_hash 不同: %s vs %s" % (a, b))
        self.assertEqual(a["drop_random"], b["drop_random"])
        self.assertEqual(a["forwarded"], b["forwarded"])

    def test_malformed_control_does_not_crash(self):
        h = RouterHarness(seed=1)
        try:
            before = h.stats()["bad_control"]
            # 长度不足 9
            h._raw(b"\x00")
            # 0xF0 长度不对
            h._raw(struct.pack(">II", 0, 0) + bytes([0xF0]) + b"\x00" * 3)
            # 按链路 id 越界 + drop 越界
            h._raw(struct.pack(">II", 0, 0) + bytes([OP_LINK_IMPAIR]) +
                   struct.pack(">IIII", 1, 2, 2000, 0))
            h._raw(struct.pack(">II", 0, 0) + bytes([OP_LINK_IMPAIR]) +
                   struct.pack(">IIII", 0, 2, 1, 0))
            # 未知 opcode
            h._raw(struct.pack(">II", 0, 0) + bytes([0xFE]))
            # 数据帧 to 越界
            h.send_data(to=64, frm=1)

            st = h.wait_stats(lambda s: s["bad_control"] >= before + 5)
            self.assertGreaterEqual(st["bad_control"], before + 5)
            # router 仍能响应
            self.assertIn("seed", h.stats())
        finally:
            h.stop()

    def test_per_link_drop_only_affects_one_direction(self):
        h = RouterHarness(seed=2)
        try:
            h.set_link_impair(1, 2, drop=1.0, delay_ms=0)
            for _ in range(10):
                h.send_data(to=2, frm=1)
            for _ in range(10):
                h.send_data(to=3, frm=1)
            h.wait_stats(lambda s: s["received"] >= 20)
            self.assertTrue(
                wait_until(lambda: len(h.nodes[3].received) >= 10, 2.0),
                "1->3 的帧没有全部到达: %d" % len(h.nodes[3].received))
            self.assertEqual(len(h.nodes[2].received), 0,
                             "1->2 被按链路丢弃，不该到达")
            st = h.stats()
            self.assertGreaterEqual(st["drop_random"], 10)
            self.assertGreaterEqual(st["forwarded"], 10)
        finally:
            h.stop()

    def test_delay_queue_full_is_counted(self):
        h = RouterHarness(seed=3, max_delayed=1)
        try:
            h.set_impairment(drop=0, delay_ms=500)
            h.send_data(to=1, frm=2)
            h.send_data(to=1, frm=2)
            st = h.wait_stats(lambda s: s["queue_full"] >= 1)
            self.assertGreaterEqual(st["queue_full"], 1)
            self.assertGreaterEqual(st["delayed"], 1)
            self.assertLessEqual(st["delay_queue_depth"], 1)
            # 队列满后 router 仍然能响应统计
            self.assertIn("queue_full", h.stats())
        finally:
            h.stop()

    def test_reset_stats_zeros_counters_and_reseeds(self):
        h = RouterHarness(seed=7)
        try:
            h.set_impairment(drop=0.5, delay_ms=0)
            for _ in range(20):
                h.send_data(to=1, frm=2)
            h.wait_stats(lambda s: s["received"] >= 20)
            h.reset_stats()
            st = h.stats()
            self.assertEqual(st["received"], 0)
            self.assertEqual(st["forwarded"], 0)
            self.assertEqual(st["drop_random"], 0)
            self.assertEqual(st["decision_hash"], 1469598103934665603)
            self.assertEqual(st["seed"], 7)
        finally:
            h.stop()


if __name__ == "__main__":
    unittest.main(verbosity=2)
