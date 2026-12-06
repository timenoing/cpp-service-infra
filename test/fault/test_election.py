#!/usr/bin/env python3
"""6.5840 Lab 3A 风格的选主测试。

跑法:
    python3 test/fault/test_election.py -v
    python3 -m unittest discover -s test/fault -v
"""

import random
import time
import unittest

from cluster import Cluster, ELECTION_TIMEOUT, seed_tests


class Lab3A(unittest.TestCase):
    def setUp(self):
        self.cfg = None
        seed_tests(default=20261118)

    def tearDown(self):
        if self.cfg:
            self.cfg.stop()
            self.cfg = None

    def cluster(self, n):
        self.cfg = Cluster(n, timeout=120).start()
        return self.cfg

    # ---------------------------------------------------------------

    def test_initial_election(self):
        """TestInitialElection3A：选主后 term 和 leader 都不动。"""
        cfg = self.cluster(3)
        cfg.begin("Test (3A): initial election")

        leader = cfg.check_one_leader(3.0)
        snapshot = cfg.check_terms_stable(1.0)
        self.assertIn(leader, snapshot)

        again = cfg.check_one_leader(1.0)
        self.assertEqual(leader, again, "无故障时 leader 不该变")
        cfg.check_terms()
        cfg.check_terms_stable(1.0)
        cfg.end()

    def test_reelection(self):
        """TestReElection3A：断开 leader 要重选，重连回来不能一直抢。"""
        cfg = self.cluster(3)
        cfg.begin("Test (3A): re-election")

        old = cfg.check_one_leader(3.0)
        cfg.disconnect(old)
        new = cfg.check_one_leader(3.0)
        self.assertNotEqual(new, old, "断开旧 leader 后应该选出别的节点")

        # 旧 leader 回来会触发一次重新选举，之后必须稳定
        cfg.connect(old)
        time.sleep(ELECTION_TIMEOUT)
        cfg.check_one_leader(3.0)
        cfg.check_terms_stable(1.0)
        cfg.end()

    def test_no_leader_without_majority(self):
        """3 节点里只剩 1 个可达，不该有 leader。"""
        cfg = self.cluster(3)
        cfg.begin("Test (3A): no leader without majority")

        leader = cfg.check_one_leader(3.0)
        others = [i for i in range(1, 4) if i != leader]
        cfg.disconnect(leader)
        cfg.disconnect(others[0])
        cfg.check_no_leader(1.5)

        cfg.connect(others[0])
        cfg.check_one_leader(3.0)
        cfg.connect(leader)
        time.sleep(ELECTION_TIMEOUT)
        cfg.check_one_leader(3.0)
        cfg.check_terms_stable(1.0)
        cfg.end()

    def test_many_elections(self):
        """TestManyElections3A：5 节点反复断开 1-2 个，每次都该有唯一 leader。"""
        cfg = self.cluster(5)
        cfg.begin("Test (3A): many elections")

        for _ in range(6):
            leader = cfg.check_one_leader(3.0)
            others = [i for i in range(1, 6)
                      if i != leader and i not in cfg.net_down]
            for i in random.sample(others, random.randint(0, min(2, len(others)))):
                cfg.disconnect(i)

            cfg.check_one_leader(3.0)
            for i in range(1, 6):
                cfg.connect(i)
            time.sleep(0.8)
            cfg.check_one_leader(3.0)
            cfg.check_terms_stable(0.5)
        cfg.end()

    def test_old_leader_becomes_follower(self):
        """旧 leader 重连后应该退成 floower，而不是卡在 candidate。"""
        cfg = self.cluster(3)
        cfg.begin("Test (3A): old leader becomes follower")

        old = cfg.check_one_leader(3.0)
        cfg.disconnect(old)
        cfg.check_one_leader(3.0)
        cfg.connect(old)

        deadline = time.time() + 3.0
        role = None
        while time.time() < deadline:
            status = cfg.status(old)
            if status:
                role = status["role"]
                if role == "floower":
                    break
            time.sleep(0.05)
        self.assertEqual(
            role, "floower",
            "旧 leader 重连后没有退位, logs=%s" % cfg.logs())
        cfg.check_one_leader(3.0)
        cfg.check_terms_stable(1.0)
        cfg.end()


if __name__ == "__main__":
    unittest.main(verbosity=2)
