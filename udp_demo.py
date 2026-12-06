"""本地 UDP 装配：两路样例发送、单一接收端、下游监听端。

所有套接字都在本进程内，收发只走 127.0.0.1（或配置的本机地址），
用于演练页自测，不对外网开放。
"""
from __future__ import annotations

import json
import os
import select
import socket
import threading
import time
from collections import deque
from typing import Any

from forwarder import ReorderForwarder

MAX_BATCH = 50
MAX_PAYLOAD_CHARS = 512
DOWNSTREAM_LIMIT = 400
INPUT_LOG_LIMIT = 200


def _send_target(bind_addr: tuple[str, int]) -> tuple[str, int]:
    """通配绑定地址不能作为目标（0.0.0.0 会发出异常数据报），改发回环。"""
    host = bind_addr[0]
    if host in ("", "0.0.0.0", "::"):
        host = "127.0.0.1"
    return (host, bind_addr[1])


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise SystemExit(f"环境变量 {name} 必须是整数：{raw!r}") from exc
    return value


def _env_float(name: str, default: float) -> float:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        return float(raw)
    except ValueError as exc:
        raise SystemExit(f"环境变量 {name} 必须是数字：{raw!r}") from exc


class SendError(ValueError):
    """样例报文无法发送（参数或轮次问题）。"""


class DownstreamListener:
    """下游监控端：真实收到多少就记多少，不做去重。"""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._records: deque[dict] = deque(maxlen=DOWNSTREAM_LIMIT)
        self._total = 0
        self._received = 0
        self._parse_errors = 0
        self._received_bytes = 0
        self._max_seq = 0
        self._last_at: float | None = None

    def clear(self) -> None:
        with self._lock:
            self._records.clear()
            self._total = 0
            self._received = 0
            self._parse_errors = 0
            self._received_bytes = 0
            self._max_seq = 0
            self._last_at = None

    def record(self, data: bytes, addr: tuple[str, int]) -> None:
        received_at = time.time()
        record: dict[str, Any] = {
            "bytes": len(data),
            "from": f"{addr[0]}:{addr[1]}",
            "received_at": received_at,
        }
        try:
            packet = json.loads(data.decode("utf-8"))
            if not isinstance(packet, dict):
                raise ValueError("报文不是 JSON 对象")
            seq = packet.get("seq")
            if isinstance(seq, bool) or not isinstance(seq, int) or seq < 1:
                raise ValueError("报文缺少合法 seq")
            record.update({
                "seq": seq,
                "path": packet.get("path"),
                "round": packet.get("round"),
                "sent_at": packet.get("sent_at"),
                "forwarded_at": packet.get("forwarded_at"),
                "payload": packet.get("payload"),
            })
        except (UnicodeDecodeError, ValueError, json.JSONDecodeError):
            record["seq"] = None
            self._parse_errors += 1
        with self._lock:
            self._total += 1
            self._received_bytes += len(data)
            if record.get("seq") is not None:
                self._received += 1
                self._max_seq = max(self._max_seq, record["seq"])
                self._records.append(record)
            self._last_at = received_at

    def snapshot(self) -> dict:
        with self._lock:
            records = list(self._records)
            seqs = [r["seq"] for r in records]
            duplicates = len(seqs) - len(set(seqs))
            inversions = sum(
                1 for a, b in zip(seqs, seqs[1:]) if b < a
            )
            unique = sorted(set(seqs))
            gaps = []
            if unique:
                expected = 1
                for seq in unique:
                    if seq > expected:
                        gaps.append({"start": expected, "end": seq - 1})
                    expected = max(expected, seq + 1)
            return {
                "total_datagrams": self._total,
                "valid": self._received,
                "parse_errors": self._parse_errors,
                "received_bytes": self._received_bytes,
                "max_seq": self._max_seq,
                "duplicates": duplicates,
                "inversions": inversions,
                "unique_seqs": len(unique),
                "last_seq": seqs[-1] if seqs else None,
                "gaps": gaps,
                "last_at": self._last_at,
                "records": list(reversed(records)),
            }


class UdpDemo:
    def __init__(self, *, recv_addr: tuple[str, int], forward_addr: tuple[str, int],
                 source_a: tuple[str, int], source_b: tuple[str, int]):
        self.recv_addr = recv_addr
        self.forward_addr = forward_addr
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._send_lock = threading.Lock()

        self.listener = DownstreamListener()
        self.core = ReorderForwarder(self._forward)

        # 接收端：两路共用的监控入口。
        self._recv = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._recv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._recv.bind(recv_addr)
        self._recv.setblocking(False)

        # 下游监听端：验证"实收"的旁路。
        self._down = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._down.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._down.bind(forward_addr)
        self._down.setblocking(False)

        # 两路发送端，各自固定源端口，接收端据此区分路径。
        self._senders: dict[str, socket.socket] = {}
        for name, bind_addr in (("A", source_a), ("B", source_b)):
            sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            sock.bind(bind_addr)
            sock.setblocking(False)
            self._senders[name] = sock
        self._source_ports = {
            name: sock.getsockname()[1] for name, sock in self._senders.items()
        }
        self._path_by_port = {
            port: name for name, port in self._source_ports.items()
        }

        # 下游旁路发送套接字。
        self._sink = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._packets_lock = threading.Lock()
        self._send_target = _send_target(recv_addr)

        self.sent: dict[str, int] = {"A": 0, "B": 0}
        self.send_errors = 0
        self._packets: deque[dict] = deque(maxlen=INPUT_LOG_LIMIT)

    # ---------------------------------------------------------------- 生命周期
    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, name="udp-engine", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=2)
        for sock in (self._recv, self._down, self._sink, *self._senders.values()):
            try:
                sock.close()
            except OSError:
                pass

    def _run(self) -> None:
        socks = [self._recv, self._down]
        while not self._stop.is_set():
            try:
                readable, _, _ = select.select(socks, [], [], 0.005)
            except (OSError, ValueError):
                break
            for sock in readable:
                self._drain_socket(sock)
            self.core.tick()

    def _drain_socket(self, sock: socket.socket) -> None:
        while True:
            try:
                data, addr = sock.recvfrom(65535)
            except BlockingIOError:
                return
            except OSError:
                return
            if sock is self._down:
                self.listener.record(data, addr)
            else:
                self._receive_upstream(data, addr)

    def _receive_upstream(self, data: bytes, addr: tuple[str, int]) -> None:
        parsed, reason = _parse_upstream(data)
        if parsed is None:
            self.core.note("warn", "bad_packet", f"收到无法解析的报文：{reason}")
            return
        path = self._path_by_port.get(addr[1])
        if path is None:
            path = "外部"
        parsed.update({
            "path": path,
            "source": f"{addr[0]}:{addr[1]}",
            "received_at": time.time(),
        })
        with self._packets_lock:
            self._packets.appendleft({
                "seq": parsed.get("seq"), "path": path,
                "source": parsed["source"], "received_at": parsed["received_at"],
                "round": parsed.get("round"), "payload": parsed.get("payload"),
            })
        self.core.handle_packet(parsed)

    # ---------------------------------------------------------------- 发送
    def send_samples(self, path: str, seqs: list[int], payload: str | None,
                     round_no: int | None) -> list[dict]:
        path = (path or "").strip().upper()
        if path not in self._senders:
            raise SendError("路径只能是 A 或 B")
        if not seqs:
            raise SendError("至少需要一个序号")
        if len(seqs) > MAX_BATCH:
            raise SendError(f"单批最多发送 {MAX_BATCH} 个序号")
        for seq in seqs:
            if isinstance(seq, bool) or not isinstance(seq, int) or seq < 1:
                raise SendError("序号必须是大于 0 的整数")
        if payload and len(payload) > MAX_PAYLOAD_CHARS:
            raise SendError(f"样例内容最多 {MAX_PAYLOAD_CHARS} 字符")

        active, current_round = self.core.round_state()
        if not active:
            raise SendError("当前没有进行中的轮次，请先开新一轮")
        if round_no is not None and round_no != current_round:
            raise SendError(f"轮次已变为第 {current_round} 轮，请刷新后重发")

        results = []
        for seq in seqs:
            packet = {
                "round": current_round,
                "path": path,
                "seq": seq,
                "payload": payload or f"样例 #{seq}",
                "sent_at": time.time(),
            }
            raw = json.dumps(packet, ensure_ascii=False).encode("utf-8")
            try:
                with self._send_lock:
                    self._senders[path].sendto(raw, self._send_target)
            except OSError as exc:
                self.send_errors += 1
                results.append({"seq": seq, "ok": False, "error": str(exc)})
                continue
            self.sent[path] += 1
            results.append({"seq": seq, "ok": True})
        return results

    def _forward(self, packet: dict) -> None:
        raw = json.dumps(packet, ensure_ascii=False).encode("utf-8")
        with self._send_lock:
            self._sink.sendto(raw, self.forward_addr)

    # ---------------------------------------------------------------- 快照
    def snapshot(self) -> dict:
        with self._packets_lock:
            recent = list(self._packets)
        return {
            "forwarder": self.core.snapshot(),
            "downstream": self.listener.snapshot(),
            "endpoints": {
                "receive": f"{self.recv_addr[0]}:{self.recv_addr[1]}",
                "forward": f"{self.forward_addr[0]}:{self.forward_addr[1]}",
                "sources": {
                    name: f"127.0.0.1:{port}"
                    for name, port in self._source_ports.items()
                },
                "sent": dict(self.sent),
                "send_errors": self.send_errors,
            },
            "recent_input": recent,
        }

    def configure(self, **kwargs) -> None:
        self.core.configure(**kwargs)

    def reset_demo(self) -> None:
        self.core.reset_demo()
        self.listener.clear()
        with self._packets_lock:
            self._packets.clear()
        self.sent = {"A": 0, "B": 0}
        self.send_errors = 0

    def begin_round(self) -> int:
        # 下游实收统计按轮对齐：新一轮开始时清零，便于本轮前后对照。
        round_no = self.core.begin_round()
        self.listener.clear()
        with self._packets_lock:
            self._packets.clear()
        return round_no

    def end_round(self) -> dict | None:
        return self.core.end_round()


def _parse_upstream(data: bytes) -> tuple[dict | None, str]:
    if len(data) > 4096:
        return None, "报文超过 4096 字节"
    try:
        packet = json.loads(data.decode("utf-8"))
    except UnicodeDecodeError:
        return None, "不是 UTF-8 文本"
    except json.JSONDecodeError as exc:
        return None, f"JSON 解析失败：{exc.msg}"
    if not isinstance(packet, dict):
        return None, "不是 JSON 对象"
    return packet, ""


def from_env() -> UdpDemo:
    return UdpDemo(
        recv_addr=(os.environ.get("RECV_HOST", "0.0.0.0"),
                   _env_int("RECV_PORT", 15000)),
        forward_addr=(os.environ.get("FORWARD_HOST", "127.0.0.1"),
                      _env_int("FORWARD_PORT", 15001)),
        source_a=(os.environ.get("SOURCE_A_HOST", "127.0.0.1"),
                  _env_int("SOURCE_A_PORT", 16101)),
        source_b=(os.environ.get("SOURCE_B_HOST", "127.0.0.1"),
                  _env_int("SOURCE_B_PORT", 16102)),
    )
