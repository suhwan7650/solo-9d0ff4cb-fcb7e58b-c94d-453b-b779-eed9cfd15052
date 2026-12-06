import unittest

from forwarder import ConfigError, ReorderForwarder


class FakeClock:
    def __init__(self, start: float = 0.0):
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class CoreTest(unittest.TestCase):
    def setUp(self):
        self.clock = FakeClock()
        self.delivered: list[int] = []
        self.core = ReorderForwarder(lambda p: self.delivered.append(p["seq"]),
                                     clock=self.clock,
                                     wall_clock=lambda: 1000.0 + self.clock.now)
        self.core.configure(max_buffer=8, gap_timeout=1.0)
        self.core.begin_round()

    def send(self, seq, path="A", round_no=None):
        ok, reason = self.core.handle_packet({
            "round": round_no if round_no is not None else self.core.snapshot()["round"],
            "path": path, "seq": seq, "payload": f"p{seq}"})
        return ok, reason

    def snapshot(self):
        return self.core.snapshot()

    def assert_buffer_within_limit(self, snap):
        self.assertLessEqual(snap["buffer_size"], snap["config"]["max_buffer"])

    def test_in_order_delivery(self):
        for seq in range(1, 6):
            ok, reason = self.send(seq)
            self.assertEqual(reason, "delivered")
        self.assertEqual(self.delivered, [1, 2, 3, 4, 5])
        snap = self.snapshot()
        self.assertEqual(snap["stats"]["delivered"], 5)
        self.assertEqual(snap["gaps"], [])
        self.assertEqual(snap["expected"], 6)

    def test_reorder_buffers_until_gap_filled(self):
        ok, reason = self.send(3)
        self.assertEqual(reason, "buffered")
        self.send(1)
        self.assertEqual(self.delivered, [1])
        self.send(2)
        self.assertEqual(self.delivered, [1, 2, 3])
        self.assertEqual(self.snapshot()["buffer_size"], 0)
        self.assertEqual(self.snapshot()["gaps"], [])

    def test_duplicate_copies_share_one_slot_and_deliver_once(self):
        self.core.configure(gap_timeout=0.5)
        self.send(2, "A")
        self.send(2, "B")
        snap = self.snapshot()
        self.assertEqual(snap["buffer_size"], 1)
        self.assertEqual(snap["stats"]["duplicates"], 1)
        self.assertEqual(snap["stats"]["unique"], 1)
        self.send(1, "B")
        self.assertEqual(self.delivered, [1, 2])
        self.send(2, "A")  # 已交付后的同号副本
        self.assertEqual(self.delivered, [1, 2])
        self.assertEqual(self.snapshot()["stats"]["duplicates"], 2)
        self.assertEqual(self.snapshot()["stats"]["delivered"], 2)

    def test_gap_timeout_records_missing_and_late_packet_dropped(self):
        self.core.configure(gap_timeout=1.0)
        self.send(2)
        self.send(4)
        self.assertEqual(self.snapshot()["waiting"]["active"], True)
        self.clock.advance(0.9)  # 未到期
        self.core.tick()
        self.assertEqual(self.delivered, [])
        self.clock.advance(0.2)  # 到期：跳过 1，交付 2，随后重新等 3
        self.core.tick()
        self.assertEqual(self.delivered, [2])
        self.assertEqual(self.snapshot()["gaps"], [{"start": 1, "end": 1}])
        self.assertEqual(self.snapshot()["expected"], 3)
        self.assertNotEqual(self.snapshot()["waiting"]["active"], False)
        self.clock.advance(1.1)  # 第二个缺号区间也到期
        self.core.tick()
        self.assertEqual(self.delivered, [2, 4])
        snap = self.snapshot()
        self.assertEqual(snap["gaps"], [{"start": 1, "end": 1},
                                        {"start": 3, "end": 3}])
        self.assertEqual(snap["expected"], 5)
        ok, reason = self.send(1)  # 迟到的旧报文
        self.assertEqual((ok, reason), (False, "late_old"))
        self.assertEqual(self.delivered, [2, 4])
        self.assertEqual(self.snapshot()["stats"]["late"], 1)
        self.assert_buffer_within_limit(snap)

    def test_wait_deadline_not_reset_by_later_packets(self):
        self.core.configure(gap_timeout=1.0)
        self.send(2)
        self.clock.advance(0.6)
        self.send(6)  # 不应重置计时
        self.clock.advance(0.5)
        self.core.tick()
        self.assertEqual(self.delivered, [2])
        self.assertEqual(self.snapshot()["gaps"], [{"start": 1, "end": 1}])
        self.clock.advance(1.0)  # 新缺号区间 3–5 需要独立等待
        self.core.tick()
        self.assertEqual(self.delivered, [2, 6])
        self.assertEqual(self.snapshot()["gaps"],
                         [{"start": 1, "end": 1}, {"start": 3, "end": 5}])

    def test_full_buffer_drop_policy(self):
        self.core.configure(max_buffer=2, gap_timeout=1.0, overflow_policy="drop")
        self.send(3)
        self.send(4)
        ok, reason = self.send(5)
        self.assertEqual((ok, reason), (False, "buffer_full_drop"))
        snap = self.snapshot()
        self.assertEqual(snap["buffer_size"], 2)
        self.assert_buffer_within_limit(snap)
        self.assertEqual(snap["stats"]["dropped_full"], 1)
        self.clock.advance(1.1)
        self.core.tick()  # 跳过缺号 1、2 后，缓冲中的 3、4 连续交付
        self.assertEqual(self.delivered, [3, 4])
        self.assertEqual(snap["stats"]["max_buffer_seen"], 2)
        self.assertIn("buffer_full_drop",
                      [e["kind"] for e in snap["events"]])

    def test_full_buffer_skip_policy_jumps_forward(self):
        self.core.configure(max_buffer=2, gap_timeout=1.0, overflow_policy="skip")
        self.send(3)
        self.send(4)
        ok, reason = self.send(5)
        self.assertEqual(reason, "buffer_full_skip")
        self.assertEqual(self.delivered, [3, 4, 5])
        snap = self.snapshot()
        self.assertEqual(snap["gaps"], [{"start": 1, "end": 2}])
        self.assertEqual(snap["stats"]["missing"], 2)
        self.assertEqual(snap["stats"]["skips_full"], 1)
        self.assertEqual(snap["expected"], 6)
        self.assert_buffer_within_limit(snap)
        kinds = [e["kind"] for e in snap["events"]]
        self.assertIn("buffer_full_skip", kinds)

    def test_skip_policy_keeps_smallest_pending(self):
        self.core.configure(max_buffer=2, gap_timeout=1.0, overflow_policy="skip")
        self.send(5)
        self.send(7)
        ok, reason = self.send(6)  # 满缓冲但 6 是最小待处理项
        self.assertEqual(reason, "buffer_full_skip")
        self.assertEqual(self.delivered, [5, 6, 7])
        self.assertEqual(self.snapshot()["gaps"], [{"start": 1, "end": 4}])
        self.assertEqual(self.snapshot()["buffer_size"], 0)

    def test_skip_policy_below_smallest_pending_gets_delivered(self):
        self.core.configure(max_buffer=1, gap_timeout=1.0, overflow_policy="skip")
        self.send(4)
        ok, reason = self.send(5)
        self.assertEqual(reason, "buffer_full_skip")
        self.assertEqual(self.delivered, [4, 5])
        self.assertEqual(self.snapshot()["gaps"], [{"start": 1, "end": 3}])

    def test_duplicates_do_not_count_as_overflow(self):
        self.core.configure(max_buffer=2, gap_timeout=1.0)
        self.send(3)
        self.send(3)
        self.send(4)
        self.send(3)  # 副本仍忽略，不触发满缓冲
        snap = self.snapshot()
        self.assertEqual(snap["stats"]["duplicates"], 2)
        self.assertEqual(snap["stats"]["dropped_full"], 0)
        self.assertEqual(snap["buffer_size"], 2)

    def test_stale_round_and_invalid_seq_rejected(self):
        self.send(1)
        ok, reason = self.send(2, round_no=99)
        self.assertEqual(reason, "stale_round")
        self.assertEqual(self.snapshot()["stats"]["received"], 1)
        for bad in (0, -1, True, "2", None, 2.0):
            self.assertEqual(self.core.handle_packet({"seq": bad})[1], "invalid_seq")

    def test_new_round_resets_progress_and_archives_history(self):
        self.send(1)
        self.send(2)
        self.core.begin_round()
        snap = self.snapshot()
        self.assertEqual(snap["round"], 2)
        self.assertEqual(snap["expected"], 1)
        self.assertEqual(snap["buffer_size"], 0)
        self.assertEqual(snap["history"][-1]["delivered"], 2)
        self.send(1)
        self.assertEqual(self.delivered, [1, 2, 1])

    def test_late_packets_from_previous_round_rejected(self):
        self.core.begin_round()
        ok, reason = self.send(1, round_no=1)
        self.assertEqual(reason, "stale_round")
        self.assertEqual(self.delivered, [])

    def test_end_round_discards_pending(self):
        self.send(2)
        summary = self.core.end_round()
        self.assertEqual(summary["pending_discarded"], 1)
        self.assertEqual(self.delivered, [])
        ok, reason = self.send(1)
        self.assertEqual(reason, "no_round")

    def test_config_validation(self):
        with self.assertRaises(ConfigError):
            self.core.configure(max_buffer=0)
        with self.assertRaises(ConfigError):
            self.core.configure(max_buffer=201)
        with self.assertRaises(ConfigError):
            self.core.configure(gap_timeout=0.01)
        with self.assertRaises(ConfigError):
            self.core.configure(gap_timeout="abc")
        with self.assertRaises(ConfigError):
            self.core.configure(overflow_policy="nope")
        self.send(3)
        self.send(4)
        with self.assertRaises(ConfigError):
            self.core.configure(max_buffer=1)

    def test_send_failure_does_not_crash(self):
        def boom(_):
            raise OSError("down")

        core = ReorderForwarder(boom, clock=self.clock,
                                wall_clock=lambda: 0.0)
        core.begin_round()
        ok, reason = core.handle_packet({"round": 1, "seq": 1})
        self.assertTrue(ok)
        snap = core.snapshot()
        self.assertEqual(snap["stats"]["send_failures"], 1)
        self.assertEqual(snap["stats"]["delivered"], 0)
        self.assertEqual(snap["expected"], 2)

    def test_snapshot_pending_is_sorted_by_seq(self):
        self.send(7)
        self.send(3)
        self.send(5)
        seqs = [p["seq"] for p in self.snapshot()["pending"]]
        self.assertEqual(seqs, [3, 5, 7])

    def test_wait_remaining_counts_down_and_clears(self):
        # 无等待：返回 None，调度线程应无限期阻塞。
        self.assertIsNone(self.core.wait_remaining())
        self.send(2)  # 缺 1，进入等待（setUp 里 gap_timeout=1.0）
        remaining = self.core.wait_remaining()
        self.assertIsNotNone(remaining)
        self.assertGreater(remaining, 0.0)
        self.assertLessEqual(remaining, 1.0)
        self.clock.advance(0.9)
        self.assertAlmostEqual(self.core.wait_remaining(), 0.1, places=6)
        self.clock.advance(0.2)  # 到期后剩余归 0，调度应立即 tick
        self.assertEqual(self.core.wait_remaining(), 0.0)
        self.core.tick()
        self.assertIsNone(self.core.wait_remaining())
        self.assertEqual(self.delivered, [2])


if __name__ == "__main__":
    unittest.main(verbosity=2)
