#!/usr/bin/env python3
"""MIT 6.824 / 6.5840 Lab 3C 风格用例。

覆盖：
    Persist1/2/3、UnreliableAgree、Figure8（可靠/不可靠）、
    ReliableChurn、UnreliableChurn

边界：
    - 客户端 propose/status 仍直连节点，router 丢包只作用于节点间 RPC；
    - 没有 applyCh，提交值用 leader 的 commit_index + raftlog 判定；
    - 没有 Propose 回执，start() 用 status 轮询判断是否进日志。
"""

import os
import random
import time
import unittest

from cluster import Cluster, wait_until
from raftlog import read_log, wait_log

DIRECT_MODE = os.environ.get("RAFT_MODE", "router") == "direct"


class Lab3C(unittest.TestCase):
    def setUp(self):
        self.c = Cluster(3).start()
        self.addCleanup(self.c.stop)
        self.committed = []
        random.seed(20261130)
        if not self.c.log_path(1).exists():
            self.skipTest("需要落盘：main.cpp 读 RAFT_DATA_DIR")

    # ---------- 工具 ----------

    def msgs(self, entries):
        return [m for _, _, m in entries]

    def one_record(self, data, **kw):
        idx = self.c.one(data, **kw)
        self.committed.append(data.encode() if isinstance(data, str) else data)
        return idx

    def assert_committed(self, entries):
        msgs = self.msgs(entries)
        for m in self.committed:
            self.assertIn(m, msgs, "已提交条目丢了: %r" % m)

    def final_sync(self, timeout=30.0):
        self.c.reset_network()
        self.c.check_one_leader(15.0)
        self.c.one("__sync__", retries=20, timeout=5.0)
        return self.wait_logs_equal(0, timeout=timeout)

    def wait_all_disk(self, n, timeout=8.0):
        for i in (1, 2, 3):
            wait_log(self.c.log_path(i), n, timeout=timeout)

    def wait_logs_equal(self, n, timeout=10.0):
        """等三份 raftlog 逐条一致，且每个至少 n 条。"""
        state = {"logs": None, "err": None}

        def ok():
            try:
                logs = [read_log(self.c.log_path(i)) for i in (1, 2, 3)]
            except (AssertionError, OSError) as e:
                state["err"] = e
                return False
            state["logs"] = logs
            return (all(len(l) >= n for l in logs)
                    and logs[0] == logs[1] == logs[2])

        self.assertTrue(wait_until(ok, timeout),
                        "三节点 raftlog 没一致(>=%d): %s"
                        % (n, state["logs"] or state["err"]))
        return state["logs"][0]

    def assert_prefix(self, entries, expected, count):
        got = self.msgs(entries)[:count]
        want = [e if isinstance(e, bytes) else e.encode() for e in expected]
        self.assertEqual(got, want, "已提交前缀不一致")

    # ---------- 3C ----------

    def test_persist1_all_restart(self):
        for k in range(10):
            self.c.one("p%d" % k)
        self.wait_all_disk(10)
        before = self.wait_logs_equal(10)
        self.assert_prefix(before, ["p%d" % k for k in range(10)], 10)

        for i in (1, 2, 3):
            self.c.kill9(i)
        for i in (1, 2, 3):
            self.c.restart(i)

        self.c.check_one_leader(10.0)
        self.c.one("p10", retries=10)
        entries = self.wait_logs_equal(11, timeout=15.0)
        self.assert_prefix(entries, ["p%d" % k for k in range(10)], 10)
        self.assertIn(b"p10", self.msgs(entries))

    def test_persist2_leader_and_follower(self):
        for k in range(10):
            self.c.one("q%d" % k)
        self.wait_all_disk(10)
        before = self.wait_logs_equal(10)
        self.assert_prefix(before, ["q%d" % k for k in range(10)], 10)

        lead = self.c.check_one_leader(5.0)
        victim = next(i for i in (1, 2, 3) if i != lead)
        for i in (lead, victim):
            self.c.kill9(i)
        for i in (lead, victim):
            self.c.restart(i)

        self.c.check_one_leader(10.0)
        self.c.one("q10", retries=10)
        entries = self.wait_logs_equal(11, timeout=15.0)
        self.assert_prefix(entries, ["q%d" % k for k in range(10)], 10)
        self.assertIn(b"q10", self.msgs(entries))

    def test_persist3_leader_restart(self):
        for k in range(10):
            self.c.one("r%d" % k)
        self.wait_all_disk(10)
        before = self.wait_logs_equal(10)
        self.assert_prefix(before, ["r%d" % k for k in range(10)], 10)

        old = self.c.check_one_leader(5.0)
        self.c.kill9(old)
        new = self.c.check_one_leader(10.0)
        self.assertNotEqual(new, old)

        self.c.one("r10", retries=10)
        self.c.restart(old)
        entries = self.wait_logs_equal(11, timeout=15.0)
        self.assert_prefix(entries, ["r%d" % k for k in range(10)], 10)
        self.assertIn(b"r10", self.msgs(entries))

    @unittest.skipIf(DIRECT_MODE, "direct 模式暂不支持概率丢包/延迟")
    def test_unreliable_agree(self):
        self.c.set_impairment(drop=0.15, delay_ms=20)
        try:
            for k in range(10):
                self.c.one("u%d" % k, retries=12, timeout=4.0)
        finally:
            self.c.reset_network()

        self.c.check_one_leader(10.0)
        entries = self.wait_logs_equal(10, timeout=15.0)
        msgs = self.msgs(entries)
        for k in range(10):
            self.assertIn(b"u%d" % k, msgs, "丢包恢复后少了 u%d" % k)

    def test_figure8_reliable(self):
        for k in range(5):
            self.c.one("f%d" % k)
        self.wait_all_disk(5)
        before = self.wait_logs_equal(5)
        committed = self.msgs(before)[:5]

        old = self.c.check_one_leader(5.0)
        self.c.disconnect(old)
        new = self.c.check_one_leader(10.0)
        self.assertNotEqual(new, old, "隔离旧 leader 后应选出新 leader")

        # 旧 leader 还能被客户端访问，但收不到多数派，只能攒未提交尾巴
        self.c.propose(old, "stale0")
        self.c.propose(old, "stale1")
        time.sleep(0.2)
        self.assertFalse(
            self.c.wait_committed(old, 7, 1.0),
            "少数派旧 leader 不该提交 stale*")

        self.c.one("n0", retries=10)
        self.c.one("n1", retries=10)
        self.c.one("n2", retries=10)

        self.c.connect(old)
        self.c.check_one_leader(10.0)
        entries = self.wait_logs_equal(0, timeout=15.0)
        msgs = self.msgs(entries)

        for m in committed:
            self.assertIn(m, msgs, "已提交条目丢了: %r" % m)
        for k in range(3):
            self.assertIn(b"n%d" % k, msgs)
        self.assertNotIn(b"stale0", msgs, "旧 leader 的未提交尾巴没截掉")
        self.assertNotIn(b"stale1", msgs, "旧 leader 的未提交尾巴没截掉")

    @unittest.skipIf(DIRECT_MODE, "direct 模式暂不支持概率丢包/延迟")
    def test_figure8_unreliable_3c(self):
        self.c.set_impairment(drop=0.10, delay_ms=20)
        try:
            for k in range(5):
                self.one_record("fu%d" % k, retries=20, timeout=5.0)
            self.wait_all_disk(5)

            for r in range(2):
                old = self.c.check_one_leader(15.0)
                self.c.disconnect(old)
                new = self.c.check_one_leader(15.0)
                self.assertNotEqual(new, old)

                self.c.propose(old, "fustale%d-0" % r)
                self.c.propose(old, "fustale%d-1" % r)
                time.sleep(0.2)

                for k in range(2):
                    self.one_record("fun%d-%d" % (r, k),
                                    retries=20, timeout=5.0)

                self.c.connect(old)
                self.c.check_one_leader(15.0)
        finally:
            self.c.reset_network()

        entries = self.final_sync()
        self.assert_committed(entries)
        msgs = self.msgs(entries)
        for r in range(2):
            self.assertNotIn(("fustale%d-0" % r).encode(), msgs)
            self.assertNotIn(("fustale%d-1" % r).encode(), msgs)

    def test_reliable_churn_3c(self):
        for r in range(6):
            self.c.check_one_leader(10.0)
            victim = random.choice([1, 2, 3])
            self.c.disconnect(victim)

            for k in range(2):
                self.one_record("rc%d-%d" % (r, k),
                                retries=15, timeout=5.0)

            self.c.connect(victim)
            self.c.check_one_leader(10.0)

            if r % 2 == 1:
                live = [i for i in (1, 2, 3) if i not in self.c.net_down]
                v2 = random.choice(live)
                self.c.kill9(v2)
                time.sleep(0.2)
                self.c.restart(v2)
                self.c.check_one_leader(15.0)

        entries = self.final_sync()
        self.assert_committed(entries)

    @unittest.skipIf(DIRECT_MODE, "direct 模式暂不支持概率丢包/延迟")
    def test_unreliable_churn_3c(self):
        self.c.set_impairment(drop=0.12, delay_ms=20)
        try:
            for r in range(4):
                self.c.check_one_leader(15.0)
                victim = random.choice([1, 2, 3])
                self.c.disconnect(victim)

                for k in range(2):
                    self.one_record("uc%d-%d" % (r, k),
                                    retries=20, timeout=5.0)

                self.c.connect(victim)
                self.c.check_one_leader(15.0)

                if r % 2 == 1:
                    live = [i for i in (1, 2, 3)
                            if i not in self.c.net_down]
                    v2 = random.choice(live)
                    self.c.kill9(v2)
                    time.sleep(0.2)
                    self.c.restart(v2)
                    self.c.check_one_leader(15.0)
        finally:
            self.c.reset_network()

        entries = self.final_sync()
        self.assert_committed(entries)

    def test_follower_commit_and_apply(self):
        """leader 写 10 条，三个节点 commit/apply 都要追平。"""
        lead = self.c.check_one_leader(3.0)
        base = (self.c.status(lead) or {}).get("commit_index", 0)
        for i in range(10):
            self.c.one("fc-%d" % i)

        def synced():
            st = self.c.sample()
            return all(
                (s or {}).get("commit_index", -1) >= base + 10 and
                (s or {}).get("apply_index", -1) >= base + 10
                for s in st.values()
            )

        self.assertTrue(wait_until(synced, 5.0),
                        "follower 未追平: %s" % self.c.sample())


if __name__ == "__main__":
    unittest.main(verbosity=2)
