"""端到端：真实 UDP 套接字 + Flask 测试客户端，验证两路、丢包、迟到、满缓冲。"""
import json
import socket
import time
import unittest

from app import create_app
from udp_demo import UdpDemo

RECV_PORT = 15900
FWD_PORT = 15901
SRC_A = 16901
SRC_B = 16902


class EndToEndTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        try:
            cls.demo = UdpDemo(
                recv_addr=("127.0.0.1", RECV_PORT),
                forward_addr=("127.0.0.1", FWD_PORT),
                source_a=("127.0.0.1", SRC_A),
                source_b=("127.0.0.1", SRC_B),
            )
        except OSError as exc:
            raise unittest.SkipTest(f"端口不可用：{exc}")
        cls.demo.start()
        cls.app = create_app(cls.demo)
        cls.app.testing = True
        cls.client = cls.app.test_client()

    @classmethod
    def tearDownClass(cls):
        cls.demo.stop()

    def setUp(self):
        try:
            self.client.post("/api/demo/reset")
        except Exception:
            self.demo.reset_demo()

    def post(self, path, body=None):
        return self.client.post(path, json=body or {})

    def state(self):
        return self.client.get("/api/state").get_json()["state"]

    def wait_downstream(self, n, timeout=2.0):
        """等到下游监听端累计 n 条实收，返回按到达顺序排列的报文。"""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            snap = self.state()["downstream"]
            if snap["valid"] >= n:
                return list(reversed(snap["records"]))
            time.sleep(0.01)
        return list(reversed(self.state()["downstream"]["records"]))

    def test_full_flow_two_paths(self):
        self.post("/api/config", {"max_buffer": 8, "gap_timeout_ms": 300,
                                  "overflow_policy": "drop"})
        self.assertEqual(self.post("/api/round/start").status_code, 200)
        round_no = self.state()["forwarder"]["round"]
        # 1、3 从 A 路先到，2 从 B 路补齐；4 的副本从两路各发一次
        self.assertEqual(self.post("/api/send", {"path": "A", "seqs": "1"}).status_code, 200)
        self.assertEqual(self.post("/api/send", {"path": "A", "seqs": "3"}).status_code, 200)
        time.sleep(0.02)
        self.post("/api/send", {"path": "B", "seqs": "2"})
        time.sleep(0.02)
        self.post("/api/send", {"path": "B", "seqs": "4"})
        self.post("/api/send", {"path": "A", "seqs": "4"})
        time.sleep(0.05)  # 小于 300 ms 等待时限，缺号 2 应及时补齐
        got = self.wait_downstream(4)
        self.assertEqual([p["seq"] for p in got], [1, 2, 3, 4])
        self.assertEqual(len({p["seq"] for p in got}), 4)
        for p in got:
            self.assertEqual(p["round"], round_no)
        snap = self.state()
        self.assertEqual(snap["forwarder"]["stats"]["delivered"], 4)
        self.assertEqual(snap["forwarder"]["stats"]["duplicates"], 1)
        self.assertEqual(snap["forwarder"]["gaps"], [])
        self.assertEqual(snap["downstream"]["duplicates"], 0)
        self.assertEqual(snap["downstream"]["inversions"], 0)

    def test_gap_timeout_then_late_packet_not_forwarded(self):
        self.post("/api/config", {"max_buffer": 8, "gap_timeout_ms": 400,
                                  "overflow_policy": "drop"})
        self.post("/api/round/start")
        self.post("/api/send", {"path": "A", "seqs": "2"})
        self.post("/api/send", {"path": "B", "seqs": "3"})
        time.sleep(0.05)
        snap = self.state()
        self.assertEqual(snap["forwarder"]["pending"][0]["seq"], 2)
        self.assertTrue(snap["forwarder"]["waiting"]["active"])
        got = self.wait_downstream(2, timeout=2.0)
        self.assertEqual([p["seq"] for p in got], [2, 3])
        snap = self.state()
        self.assertEqual(snap["forwarder"]["gaps"], [{"start": 1, "end": 1}])
        self.assertEqual(snap["forwarder"]["stats"]["missing"], 1)
        # 迟到的 1 不再转发
        self.post("/api/send", {"path": "A", "seqs": "1"})
        time.sleep(0.15)
        snap = self.state()
        self.assertEqual(snap["forwarder"]["stats"]["late"], 1)
        self.assertEqual(snap["forwarder"]["stats"]["delivered"], 2)
        self.assertEqual(snap["downstream"]["valid"], 2)
        kinds = [e["kind"] for e in snap["forwarder"]["events"]]
        self.assertIn("gap_timeout", kinds)
        self.assertIn("late_old", kinds)

    def test_buffer_limit_drop_visible_on_page(self):
        self.post("/api/config", {"max_buffer": 2, "gap_timeout_ms": 1000,
                                  "overflow_policy": "drop"})
        self.post("/api/round/start")
        for seq in (3, 4, 5):
            self.post("/api/send", {"path": "A", "seqs": str(seq)})
            time.sleep(0.01)
        snap = self.state()
        self.assertEqual(snap["forwarder"]["buffer_size"], 2)
        self.assertEqual(snap["forwarder"]["stats"]["dropped_full"], 1)
        self.assertEqual(snap["forwarder"]["config"]["max_buffer"], 2)
        ev = [e for e in snap["forwarder"]["events"] if e["kind"] == "buffer_full_drop"]
        self.assertTrue(ev and "缓冲已满" in ev[-1]["text"])

    def test_buffer_limit_skip_policy(self):
        self.post("/api/config", {"max_buffer": 2, "gap_timeout_ms": 1000,
                                  "overflow_policy": "skip"})
        self.post("/api/round/start")
        for seq in (3, 4, 5):
            self.post("/api/send", {"path": "A", "seqs": str(seq)})
            time.sleep(0.01)
        got = self.wait_downstream(3)
        self.assertEqual([p["seq"] for p in got], [3, 4, 5])
        snap = self.state()
        self.assertEqual(snap["forwarder"]["gaps"], [{"start": 1, "end": 2}])
        self.assertEqual(snap["forwarder"]["stats"]["skips_full"], 1)
        ev = [e for e in snap["forwarder"]["events"] if e["kind"] == "buffer_full_skip"]
        self.assertTrue(ev and "提前跳号" in ev[-1]["text"])

    def test_duplicate_before_delivery_occupies_one_slot(self):
        self.post("/api/config", {"max_buffer": 1, "gap_timeout_ms": 400,
                                  "overflow_policy": "drop"})
        self.post("/api/round/start")
        # 1 缺失；2 从两路各来一次 => 只占一条，且不会因第二份触发满缓冲
        self.post("/api/send", {"path": "A", "seqs": "2"})
        time.sleep(0.02)
        self.post("/api/send", {"path": "B", "seqs": "2"})
        time.sleep(0.02)
        self.post("/api/send", {"path": "B", "seqs": "1"})
        got = self.wait_downstream(2)
        self.assertEqual([p["seq"] for p in got], [1, 2])
        snap = self.state()
        self.assertEqual(snap["forwarder"]["stats"]["duplicates"], 1)
        self.assertEqual(snap["forwarder"]["stats"]["dropped_full"], 0)

    def test_stale_round_after_new_round(self):
        self.post("/api/round/start")
        r1 = self.state()["forwarder"]["round"]
        self.post("/api/round/start")
        r1 = r1
        # 用旧轮次号重发
        res = self.post("/api/send", {"path": "A", "seqs": "1", "round": r1})
        self.assertEqual(res.status_code, 400)
        self.assertIn("轮次已变", res.get_json()["error"])

    def test_config_rejects_shrinking_below_occupancy(self):
        self.assertEqual(self.post("/api/config", {"max_buffer": 5}).status_code, 200)
        self.post("/api/round/start")
        self.post("/api/send", {"path": "A", "seqs": "3-5"})
        time.sleep(0.03)
        res = self.post("/api/config", {"max_buffer": 2})
        self.assertEqual(res.status_code, 400)
        self.assertIn("不能把上限", res.get_json()["error"])

    def test_index_and_state_pages(self):
        index = self.client.get("/")
        self.assertEqual(index.status_code, 200)
        body = index.get_data(as_text=True)
        self.assertIn("序号转发演练", body)
        state = self.client.get("/api/state").get_json()
        self.assertTrue(state["ok"])
        self.assertIn("forwarder", state["state"])
        self.assertIn("downstream", state["state"])

    def schedule(self):
        return self.state()["schedule"]

    def raw_send(self, packets):
        """不经页面接口，直接按规定格式向接收端口灌报文，制造持续可读。"""
        sender = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            sender.bind(("127.0.0.1", 0))
            for packet in packets:
                sender.sendto(json.dumps(packet, ensure_ascii=False).encode(),
                              ("127.0.0.1", RECV_PORT))
        finally:
            sender.close()

    def test_scheduler_services_downstream_between_upstream_batches(self):
        """上游持续可读时，每批固定条数之后必须收一次下游，实收与交付对齐。"""
        self.post("/api/config", {"max_buffer": 200, "gap_timeout_ms": 400,
                                  "overflow_policy": "drop"})
        self.post("/api/round/start")
        round_no = self.state()["forwarder"]["round"]
        batch = self.schedule()["upstream_batch"]
        # 先制造缺号 1，再灌顺序报文：缺号到期时核心会连续交付，
        # 下游必须边转发边收，否则监听套接字会丢包。
        self.raw_send([{"round": round_no, "seq": 2}])
        total = 160
        self.raw_send([{"round": round_no, "seq": seq}
                       for seq in range(3, total + 1)])
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            snap = self.state()
            if snap["forwarder"]["stats"]["delivered"] >= total - 1:
                break
            time.sleep(0.01)
        snap = self.state()
        records = snap["downstream"]["records"]  # 最新在前
        self.assertEqual(records[0]["seq"], max(p["seq"] for p in records))
        self.assertEqual(snap["forwarder"]["stats"]["delivered"], total - 1)
        # 接收端套接字缓冲有限，单次快速灌包允许接收端丢上游包（udp 语义），
        # 但已交付的每一条都必须在下游实收里出现。
        self.assertEqual(snap["downstream"]["total_datagrams"],
                         snap["downstream"]["valid"])
        self.assertEqual(snap["downstream"]["valid"], snap["forwarder"]["stats"]["delivered"])
        self.assertEqual(snap["downstream"]["inversions"], 0)
        self.assertEqual(snap["forwarder"]["gaps"], [{"start": 1, "end": 1}])
        self.assertGreaterEqual(self.schedule()["passes"], total // batch)
        self.assertGreater(self.schedule()["upstream_batches"], 0)
        self.assertGreater(self.schedule()["downstream_yield"], 0)

    def test_gap_timeout_fires_while_upstream_saturated(self):
        """上游一直可读也不能推迟缺号到期；下游实收与已交付逐条对齐。"""
        self.post("/api/config", {"max_buffer": 200, "gap_timeout_ms": 200,
                                  "overflow_policy": "drop"})
        self.post("/api/round/start")
        round_no = self.state()["forwarder"]["round"]
        self.raw_send([{"round": round_no, "seq": 1}])
        start = time.monotonic()
        deadline = start + 0.6
        # 1 缺失；持续灌入 3..200（含副本），让接收端口在等待期内始终可读。
        while time.monotonic() < deadline:
            self.raw_send([{"round": round_no, "seq": seq, "payload": "x" * 600}
                           for seq in range(3, 200)])
        snap = self.state()
        self.assertEqual(snap["forwarder"]["gaps"], [{"start": 2, "end": 2}])
        # 持续灌副本会刷满事件环形缓冲，用累计计数确认缺号到期已结算。
        self.assertGreaterEqual(snap["forwarder"]["stats"]["gap_events"], 1,
                                "上游持续可读时缺号到期也必须被结算")
        self.assertGreater(snap["forwarder"]["expected"], 3)
        self.assertEqual(snap["forwarder"]["stats"]["delivered"],
                         snap["downstream"]["valid"],
                         "下游实收必须与已交付逐条对齐，不能因上游突发丢包")
        self.assertEqual(snap["downstream"]["inversions"], 0)


class SchedulerLifecycleTest(unittest.TestCase):
    """空闲休眠 / 来包唤醒 / 停机退出需要独占的收发线程与端口。"""

    def setUp(self):
        self.demo = UdpDemo(
            recv_addr=("127.0.0.1", 15920),
            forward_addr=("127.0.0.1", 15921),
            source_a=("127.0.0.1", 16921),
            source_b=("127.0.0.1", 16922),
        )
        self.demo.core.configure(max_buffer=8, gap_timeout=0.3)
        self.demo.core.begin_round()
        self.demo.start()
        self.round_no = self.demo.core.round_state()[1]
        time.sleep(0.05)
        self.sender = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sender.bind(("127.0.0.1", 0))

    def tearDown(self):
        self.sender.close()
        self.demo.stop()

    def send(self, *seqs):
        for seq in seqs:
            self.sender.sendto(json.dumps({"round": self.round_no, "seq": seq}).encode(),
                               ("127.0.0.1", 15920))

    def wait_downstream(self, n, timeout=1.5):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.demo.listener.snapshot()["valid"] >= n:
                return
            time.sleep(0.005)

    def test_idle_blocks_without_spinning(self):
        passes = self.demo.schedule_passes
        time.sleep(0.3)
        self.assertLessEqual(self.demo.schedule_passes - passes, 2,
                             "无包无等待时应阻塞休眠，而不是定时轮询")

    def test_wakes_on_packet_and_sleeps_until_gap_deadline(self):
        self.send(1)
        self.wait_downstream(1)
        self.assertEqual(self.demo.listener.snapshot()["valid"], 1)
        # 缺 2 待等 300ms：期间应按剩余时限休眠，不能让 tick 空转。
        self.send(3)
        time.sleep(0.02)
        passes = self.demo.schedule_passes
        time.sleep(0.15)
        self.assertLessEqual(self.demo.schedule_passes - passes, 2)
        self.wait_downstream(2)
        snap = self.demo.core.snapshot()
        self.assertEqual(snap["gaps"], [{"start": 2, "end": 2}])
        self.assertEqual([r["seq"] for r in
                         reversed(self.demo.listener.snapshot()["records"])], [1, 3])

    def test_stop_wakes_idle_thread_quickly(self):
        time.sleep(0.05)  # 进入空闲阻塞
        start = time.monotonic()
        self.demo.stop()
        elapsed = time.monotonic() - start
        self.assertLess(elapsed, 0.3, f"停机耗时 {elapsed:.3f}s，应能唤醒休眠线程")
        self.assertFalse(self.demo._thread.is_alive())


if __name__ == "__main__":
    unittest.main(verbosity=2)
