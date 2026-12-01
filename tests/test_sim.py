"""关键性质测试：链路语义、去重重组、ACK 约束不变量与场景级正确性。"""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from multipath_sim.sim import Clock, Message, Path, DATA, ACK, PROBE
from multipath_sim.receiver import Receiver
from multipath_sim.sender import Sender
from multipath_sim.policy import FailCountPolicy, ProgressPolicy
from multipath_sim.scenarios import SCENARIOS, TOTAL_CHUNKS, build_paths
from multipath_sim.run import run_once, expected_payload


class LinkSemanticsTest(unittest.TestCase):
    def test_drop_and_delay_windows(self):
        clock = Clock()
        got = []
        path = Path.build("X", 1.0, 1.0,
                          fwd_faults=[(0, 5, "drop", 0), (5, 10, "delay", 3.0)])
        # t=2 落入 drop 窗口
        m1 = Message(DATA, 1, 10, "X", 2)
        clock.schedule(2, lambda: path.forward.transmit(
            clock, m1, lambda m: got.append(("drop?", clock.now))))
        # t=7 落入 delay 窗口：基础 1 + 额外 3 = 4 拍后到达
        m2 = Message(DATA, 2, 10, "X", 7)
        clock.schedule(7, lambda: path.forward.transmit(
            clock, m2, lambda m: got.append(("delayed", clock.now))))
        # t=12 无故障：基础 1 拍后到达
        m3 = Message(DATA, 3, 10, "X", 12)
        clock.schedule(12, lambda: path.forward.transmit(
            clock, m3, lambda m: got.append(("normal", clock.now))))
        clock.run(stop=lambda: clock.now > 14)
        kinds = [g[0] for g in got]
        self.assertNotIn("drop?", kinds)
        self.assertEqual(got[0], ("delayed", 11))
        self.assertEqual(got[1], ("normal", 13))
        self.assertEqual(path.forward.dropped_msgs, 1)

    def test_one_way_independence(self):
        # 正向黑洞不影响反向链路
        path = Path.build("X", 1.0, 1.0, fwd_faults=[(0, 99, "drop", 0)])
        self.assertTrue(path.forward.is_blackholed(10))
        self.assertFalse(path.reverse.is_blackholed(10))


class ReceiverTest(unittest.TestCase):
    def test_reorder_dedup_and_frontier(self):
        paths = [Path.build("A", 1, 1), Path.build("B", 1, 1)]
        rx = Receiver(3, paths)
        clock = Clock()

        class FakeSender:
            def __init__(self):
                self.acks = []

            def handle(self, c, m):
                self.acks.append(m.seq)

        s = FakeSender()
        clock.schedule(0, lambda: rx.handle(
            clock, Message(DATA, 1, 10, "A", 0), s))  # 乱序
        clock.schedule(0, lambda: rx.handle(
            clock, Message(DATA, 0, 10, "A", 0), s))
        clock.schedule(0, lambda: rx.handle(
            clock, Message(DATA, 0, 10, "B", 0), s))  # 重复：去重回 ACK
        clock.schedule(0, lambda: rx.handle(
            clock, Message(DATA, 2, 10, "B", 0), s))
        clock.run(stop=lambda: clock.now >= 2)
        self.assertEqual(rx.frontier, 3)
        self.assertEqual(rx.dup_data, 1)
        self.assertEqual(sorted(s.acks), [0, 0, 1, 2])  # 重复块也回 ACK
        self.assertEqual(rx.final_bytes(), expected_payload()[:30])

    def test_probe_does_not_touch_reassembly(self):
        paths = [Path.build("A", 1, 1)]
        rx = Receiver(2, paths)
        clock = Clock()

        class S:
            def __init__(self):
                self.reply = None

            def handle(self, c, m):
                self.reply = m
        s = S()
        clock.schedule(0, lambda: rx.handle(
            clock, Message(PROBE, 7, 1, "A", 0), s))
        clock.run(stop=lambda: clock.now >= 2)
        self.assertEqual(rx.frontier, 0)
        self.assertEqual(s.reply.kind, "PROBE_ACK")


class InvariantTest(unittest.TestCase):
    """所有场景、两种策略：序列正确 + 无回执块永不重发 + 去重一致。"""

    def test_all_scenarios(self):
        for scn in SCENARIOS:
            for policy in (FailCountPolicy(), ProgressPolicy()):
                with self.subTest(scn=scn["id"], policy=policy.name):
                    r = run_once(scn, policy)
                    self.assertTrue(r["correct"])
                    self.assertEqual(r["final_seq_len"],
                                     TOTAL_CHUNKS * 10)

    def test_acked_chunk_never_resent(self):
        # 直接在最恶劣的 S3 上插桩：任何 DATA 发送时 seq 不得已在 acked 中
        from multipath_sim import run as runmod

        orig_send = Sender._send
        violations = []

        def guarded_send(self, seq, reason):
            if seq in self.acked:
                violations.append((round(self.clock.now, 3), seq))
            return orig_send(self, seq, reason)

        Sender._send = guarded_send
        try:
            scn = next(s for s in SCENARIOS if s["id"].startswith("S3"))
            for policy in (FailCountPolicy(), ProgressPolicy()):
                run_once(scn, policy)
        finally:
            Sender._send = orig_send
        self.assertEqual(violations, [])

    def test_probe_slow_but_alive_marked_ok(self):
        # S4：B 探活 RTT 偏大但期限内应答，状态必须始终是 ok 而非 down
        scn = next(s for s in SCENARIOS if s["id"].startswith("S4"))
        for policy in (FailCountPolicy(), ProgressPolicy()):
            r = run_once(scn, policy)
            self.assertEqual(r["probe_end_state"]["B"]["status"], "ok")
            self.assertEqual(r["switches"], 0)

    def test_progress_policy_avoids_jitter_switch(self):
        scn = next(s for s in SCENARIOS if s["id"].startswith("S2"))
        r = run_once(scn, ProgressPolicy())
        self.assertEqual(r["switches"], 0)
        r2 = run_once(scn, FailCountPolicy())
        self.assertGreaterEqual(r2["switches"], 1)

    def test_progress_policy_resists_false_recovery(self):
        scn = next(s for s in SCENARIOS if s["id"].startswith("S3"))
        fc = run_once(scn, FailCountPolicy())
        pp = run_once(scn, ProgressPolicy())
        # 假性恢复场景下进度策略切换次数严格更少
        self.assertLess(pp["switches"], fc["switches"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
