#!/usr/bin/env python3
"""6.5840 Lab 3C：持久化（官方 Persist1/2/3 的进程级移植）。"""

import time
import unittest

from cluster import Cluster, ELECTION_TIMEOUT


def cycle(leader, k, n):
    """0-based 的 (leader+k)%n 映射回 1..n 的节点 id。"""
    return ((leader - 1 + k) % n) + 1


class TestPersistence(unittest.TestCase):
    def make(self, n, timeout=240):
        c = Cluster(n, timeout=timeout).start()
        self.addCleanup(c.stop)
        return c

    def test_persist1(self):
        c = self.make(3)
        c.begin("Test (3C): basic persistence")

        c.one_strict(11, 3, retry=True)

        # crash and re-start all
        for i in range(1, 4):
            c.restart(i)
        for i in range(1, 4):
            c.disconnect(i)
            c.connect(i)

        c.one_strict(12, 3, retry=True)

        leader1 = c.check_one_leader()
        c.disconnect(leader1)
        c.restart(leader1)
        c.connect(leader1)

        c.one_strict(13, 3, retry=True)

        leader2 = c.check_one_leader()
        c.disconnect(leader2)
        c.one_strict(14, 2, retry=True)
        c.restart(leader2)
        c.connect(leader2)

        c.wait(4, 3, -1, timeout=10.0)  # wait for leader2 to join before killing i3

        i3 = next(i for i in range(1, 4) if i != c.check_one_leader())
        c.disconnect(i3)
        c.one_strict(15, 2, retry=True)
        c.restart(i3)
        c.connect(i3)

        c.one_strict(16, 3, retry=True)
        c.end()

    def test_persist2(self):
        n = 5
        c = self.make(n, timeout=300)
        c.begin("Test (3C): more persistence")

        index = 1
        for _ in range(5):
            c.one_strict(10 + index, n, retry=True)
            index += 1

            leader1 = c.check_one_leader()
            c.disconnect(cycle(leader1, 1, n))
            c.disconnect(cycle(leader1, 2, n))
            c.one_strict(10 + index, n - 2, retry=True)
            index += 1

            c.disconnect(cycle(leader1, 0, n))
            c.disconnect(cycle(leader1, 3, n))
            c.disconnect(cycle(leader1, 4, n))

            c.restart(cycle(leader1, 1, n))
            c.restart(cycle(leader1, 2, n))
            c.connect(cycle(leader1, 1, n))
            c.connect(cycle(leader1, 2, n))
            time.sleep(ELECTION_TIMEOUT)

            c.restart(cycle(leader1, 3, n))
            c.connect(cycle(leader1, 3, n))
            c.one_strict(10 + index, n - 2, retry=True)
            index += 1

            c.connect(cycle(leader1, 4, n))
            c.connect(cycle(leader1, 0, n))

        c.one_strict(1000, n, retry=True)
        c.end()

    def test_persist3(self):
        n = 3
        c = self.make(n)
        c.begin("Test (3C): partitioned leader and one follower crash")

        c.one_strict(101, 3, retry=True)

        leader = c.check_one_leader()
        c.disconnect(cycle(leader, 2, n))
        c.one_strict(102, 2, retry=True)

        c.crash1(cycle(leader, 0, n))
        c.crash1(cycle(leader, 1, n))
        c.connect(cycle(leader, 2, n))
        c.start1(cycle(leader, 0, n))
        c.connect(cycle(leader, 0, n))

        c.one_strict(103, 2, retry=True)

        c.start1(cycle(leader, 1, n))
        c.connect(cycle(leader, 1, n))
        c.one_strict(104, 3, retry=True)
        c.end()


if __name__ == "__main__":
    unittest.main(verbosity=2)
