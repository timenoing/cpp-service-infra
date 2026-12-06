#!/usr/bin/env python3
"""6.5840 Lab 3C：Figure 8 / unreliable agreement / churn。

这些用例是官方 5 节点、长轮次场景的进程级移植。轮数可以用环境变量缩小：
    RAFT_FIGURE8_ITERS=100
    RAFT_AGREE_ITERS=20
    RAFT_CHURN_ROUNDS=6
"""

import os
import random
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor

from cluster import Cluster, ELECTION_TIMEOUT, encode_cmd, wait_until


def rnd():
    return random.getrandbits(31)


class TestFigure8(unittest.TestCase):
    def make(self, n=5, timeout=600):
        c = Cluster(n, timeout=timeout).start()
        self.addCleanup(c.stop)
        return c

    # ---------- Figure 8（可靠网络） ----------

    def test_figure8(self):
        n = 5
        iters = int(os.environ.get("RAFT_FIGURE8_ITERS", "1000"))
        c = self.make(n, timeout=600)
        c.begin("Test (3C): Figure 8")

        c.one_strict(rnd(), 1, retry=True)
        nup = n

        for it in range(iters):
            leader = None
            for i in range(1, n + 1):
                if c.status(i) is None:
                    continue
                _idx, _term, ok = c.start_entry(i, rnd())
                if ok:
                    leader = i

            if random.randrange(1000) < 100:
                time.sleep(random.random() * (ELECTION_TIMEOUT / 2))
            else:
                time.sleep(random.random() * 0.013)

            if leader is not None:
                c.kill9(leader)
                nup -= 1

            if nup < 3:
                s = random.randint(1, n)
                if s not in c.procs:
                    c.restart(s)
                    c.connect(s)
                    nup += 1

        for i in range(1, n + 1):
            if i not in c.procs:
                c.restart(i)
            c.connect(i)

        c.one_strict(rnd(), n, retry=True)
        c.end()

    # ---------- 不可靠网络下的并发提交 ----------

    def test_unreliable_agree(self):
        n = 5
        iters = int(os.environ.get("RAFT_AGREE_ITERS", "50"))
        c = self.make(n, timeout=600)
        c.begin("Test (3C): unreliable agreement")

        c.set_impairment(drop=0.15, delay_ms=20)
        try:
            with ThreadPoolExecutor(max_workers=8) as pool:
                futs = []
                for it in range(1, iters):
                    for j in range(4):
                        futs.append(pool.submit(
                            c.one, 100 * it + j, 1, 20, 3.0))
                    c.one(it, 1, 20, 3.0)
                for f in futs:
                    f.result()
        finally:
            c.set_impairment(0.0, 0)

        c.one_strict(100, n, retry=True)
        c.end()

    # ---------- Figure 8（不可靠 + 长延迟） ----------

    def test_figure8_unreliable(self):
        n = 5
        iters = int(os.environ.get("RAFT_FIGURE8_ITERS", "1000"))
        c = self.make(n, timeout=600)
        c.begin("Test (3C): Figure 8 (unreliable)")

        c.set_impairment(drop=0.10, delay_ms=20)
        c.one_strict(rnd() % 10000, 1, retry=True)
        nup = n

        for it in range(iters):
            if it == 200:
                # 近似官方 LongReordering：把节点间帧的延迟拉长
                c.set_impairment(drop=0.10, delay_ms=200)

            leader = None
            for i in range(1, n + 1):
                if c.status(i) is None:
                    continue
                _idx, _term, ok = c.start_entry(i, rnd() % 10000)
                if ok and i not in c.net_down:
                    leader = i

            if random.randrange(1000) < 100:
                time.sleep(random.random() * (ELECTION_TIMEOUT / 2))
            else:
                time.sleep(random.random() * 0.013)

            if (leader is not None
                    and random.randrange(1000) < 500):
                c.disconnect(leader)
                nup -= 1

            if nup < 3:
                s = random.randint(1, n)
                if s in c.net_down:
                    c.connect(s)
                    nup += 1

        for i in range(1, n + 1):
            c.connect(i)
        # reset_network 会同时清掉延迟队列；只 set_impairment(0,0)
        # 会把之前排队的长延迟帧留到恢复之后，拖慢追赶。
        c.reset_network()

        # 官方 cfg.one 会重试；这里先显式等所有节点追上 leader，
        # 避免 700+ 条日志在 10s 内追不完导致误判。
        deadline = time.time() + 60.0
        while time.time() < deadline:
            try:
                lead = c.check_one_leader(2.0)
            except AssertionError:
                time.sleep(0.2)
                continue
            target = (c.status(lead) or {}).get("commit_index", -1)
            state = c.sample()
            if (target >= 0
                    and all(s is not None
                            and s.get("last_log_index", -1) >= target
                            and s.get("apply_index", -1) >= target
                            for s in state.values())):
                break
            time.sleep(0.2)

        c.one_strict(rnd() % 10000, n, retry=True)
        c.end()

    # ---------- churn ----------

    def _churn(self, unreliable):
        n = 5
        rounds = int(os.environ.get("RAFT_CHURN_ROUNDS", "20"))
        c = self.make(n, timeout=600)
        name = "Test (3C): unreliable churn" if unreliable else "Test (3C): churn"
        c.begin(name)

        if unreliable:
            c.set_impairment(drop=0.12, delay_ms=20)

        stop = threading.Event()
        results = []
        lock = threading.Lock()

        def client(me):
            vals = []
            while not stop.is_set():
                x = rnd()
                try:
                    idx = c.one_strict(x, 1, retry=True, timeout=2.0)
                except AssertionError:
                    time.sleep((79 + me * 17) / 1000.0)
                    continue
                cnt, cmd = c.n_committed(idx)
                if cnt > 0 and cmd == encode_cmd(x):
                    vals.append(x)
            with lock:
                results.append(vals)

        threads = [threading.Thread(target=client, args=(me,))
                   for me in range(3)]
        for t in threads:
            t.start()

        try:
            for _ in range(rounds):
                if random.randrange(1000) < 200:
                    i = random.randint(1, n)
                    c.disconnect(i)

                if random.randrange(1000) < 500:
                    i = random.randint(1, n)
                    if i not in c.procs:
                        c.restart(i)
                    c.connect(i)

                if random.randrange(1000) < 200:
                    i = random.randint(1, n)
                    if i in c.procs:
                        c.kill9(i)

                time.sleep(ELECTION_TIMEOUT * 0.7)
        finally:
            time.sleep(ELECTION_TIMEOUT)
            c.set_impairment(0.0, 0)
            for i in range(1, n + 1):
                if i not in c.procs:
                    c.restart(i)
                c.connect(i)
            stop.set()
            for t in threads:
                t.join()

        values = [v for part in results for v in part]
        last = c.one_strict(rnd(), n, retry=True)

        # 找一个已 apply 到 last 的节点，读它的完整前缀
        node = None
        for i in range(1, n + 1):
            st = c.status(i)
            if st and st.get("apply_index", -1) >= last:
                node = i
                break
        self.assertIsNotNone(node, "没有节点 apply 到 %d: %s"
                             % (last, c.sample()))
        entries = c.log_entries(node, timeout=2.0)
        committed = {m for _, _, m in entries[:last]}

        for v in values:
            self.assertIn(encode_cmd(v), committed,
                          "committed value %r 丢失, node=%d, logs=%s"
                          % (v, node, c.logs()))
        c.end()

    def test_reliable_churn(self):
        self._churn(unreliable=False)

    def test_unreliable_churn(self):
        self._churn(unreliable=True)


if __name__ == "__main__":
    unittest.main(verbosity=2)
