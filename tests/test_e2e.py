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


if __name__ == "__main__":
    unittest.main(verbosity=2)