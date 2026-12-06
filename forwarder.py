"""有界缓冲、缺号等待、至多一次交付的序号转发核心。

核心与网络无关，便于用可控时钟做单元测试。UDP 收发的装配在 udp_demo.py。
"""
from __future__ import annotations

import threading
import time
from collections import deque
from typing import Callable

MIN_BUFFER = 1
MAX_BUFFER = 200
MIN_GAP_TIMEOUT = 0.05
MAX_GAP_TIMEOUT = 60.0
EVENT_LIMIT = 300
HISTORY_LIMIT = 10
POLICIES = ("drop", "skip")


class ConfigError(ValueError):
    """配置不合法或会破坏当前缓冲上界。"""


def _wall_time() -> float:
    return time.time()


class ReorderForwarder:
    def __init__(self, sink: Callable[[dict], None], *, clock=time.monotonic,
                 wall_clock=_wall_time):
        self._sink = sink
        self._clock = clock
        self._wall_clock = wall_clock
        self._lock = threading.RLock()

        self.max_buffer = 8
        self.gap_timeout = 1.0
        self.overflow_policy = "drop"

        self._round = 0
        self._active = False
        self._next_seq = 1
        self._buffer: dict[int, dict] = {}
        self._gaps: list[list[int]] = []
        self._waiting = False
        self._wait_deadline: float | None = None

        self._stats = self._blank_stats()
        self._events: deque[dict] = deque(maxlen=EVENT_LIMIT)
        self._history: deque[dict] = deque(maxlen=HISTORY_LIMIT)

    # ---------------------------------------------------------------- 配置
    def configure(self, *, max_buffer=None, gap_timeout=None,
                  overflow_policy=None) -> None:
        with self._lock:
            if max_buffer is not None:
                if isinstance(max_buffer, bool) or not isinstance(max_buffer, int):
                    raise ConfigError("缓冲条数必须是整数")
                if not MIN_BUFFER <= max_buffer <= MAX_BUFFER:
                    raise ConfigError(
                        f"缓冲条数必须在 {MIN_BUFFER}–{MAX_BUFFER} 之间")
                if max_buffer < len(self._buffer):
                    raise ConfigError(
                        f"当前已缓冲 {len(self._buffer)} 条，不能把上限降到 "
                        f"{max_buffer}（会立即超限）")
                self.max_buffer = max_buffer
            if gap_timeout is not None:
                try:
                    value = float(gap_timeout)
                except (TypeError, ValueError) as exc:
                    raise ConfigError("缺号等待时限必须是数字") from exc
                if value != value or not MIN_GAP_TIMEOUT <= value <= MAX_GAP_TIMEOUT:
                    raise ConfigError(
                        "缺号等待时限必须在 "
                        f"{MIN_GAP_TIMEOUT * 1000:.0f}–{MAX_GAP_TIMEOUT * 1000:.0f} 毫秒之间")
                self.gap_timeout = value
            if overflow_policy is not None:
                if overflow_policy not in POLICIES:
                    raise ConfigError("满缓冲策略只能是 drop 或 skip")
                self.overflow_policy = overflow_policy

    # ---------------------------------------------------------------- 轮次
    def begin_round(self) -> int:
        with self._lock:
            if self._active:
                self._archive("被新一轮取代", pending_discarded=len(self._buffer))
            self._round += 1
            self._active = True
            self._next_seq = 1
            self._buffer.clear()
            self._gaps.clear()
            self._waiting = False
            self._wait_deadline = None
            self._stats = self._blank_stats()
            self._event("info", "round_start",
                        f"第 {self._round} 轮开始，从序号 1 按序转发")
            return self._round

    def end_round(self) -> dict | None:
        with self._lock:
            if not self._active:
                return None
            summary = self._archive("手动结束", pending_discarded=len(self._buffer))
            self._active = False
            self._buffer.clear()
            self._gaps.clear()
            self._waiting = False
            self._wait_deadline = None
            self._event("info", "round_end",
                        f"第 {summary['round']} 轮结束，待转发 "
                        f"{summary['pending_discarded']} 条被丢弃")
            return summary

    def reset_demo(self) -> None:
        """清空轮次/统计/事件与历史，便于重复演练。"""
        with self._lock:
            self._round += 1   # 旧轮次报文会被判为 stale_round
            self._active = False
            self._next_seq = 1
            self._buffer.clear()
            self._gaps.clear()
            self._waiting = False
            self._wait_deadline = None
            self._stats = self._blank_stats()
            self._events.clear()
            self._history.clear()

    def _archive(self, reason: str, *, pending_discarded: int) -> dict:
        summary = {**self._stats, "round": self._round,
                   "pending_discarded": pending_discarded,
                   "end_reason": reason}
        self._history.append(summary)
        return summary

    # ---------------------------------------------------------------- 收包
    def handle_packet(self, packet: dict) -> tuple[bool, str]:
        seq = packet.get("seq")
        if isinstance(seq, bool) or not isinstance(seq, int) or seq < 1:
            return False, "invalid_seq"

        with self._lock:
            if not self._active:
                self._event("warn", "no_round", f"轮次未开始，丢弃 seq {seq}")
                return False, "no_round"
            if packet.get("round") != self._round:
                self._event(
                    "warn", "stale_round",
                    f"轮次不匹配（收到 {packet.get('round')}，当前 {self._round}），"
                    f"丢弃 seq {seq}")
                return False, "stale_round"

            self._expire_due()
            self._stats["received"] += 1

            # 早于续传点分两种：已交付过的是副本；落在已记录缺号区间的是迟到旧报文。
            if seq < self._next_seq:
                if self._in_gaps(seq):
                    self._stats["late"] += 1
                    self._event("warn", "late_old",
                                f"seq {seq} 属于已记录缺号，迟到旧报文不转发")
                    return False, "late_old"
                self._stats["duplicates"] += 1
                self._event("info", "duplicate",
                            f"seq {seq} 已交付过或已处理，同号副本忽略")
                return False, "duplicate"

            if seq in self._buffer:
                self._stats["duplicates"] += 1
                self._event("info", "duplicate",
                            f"seq {seq} 已在缓冲中，同号副本不占新位置")
                return False, "duplicate"

            # 缺号恰在此时到达：不必占位，直接交付并连带清空连续段。
            if seq == self._next_seq:
                self._stats["unique"] += 1
                self._deliver(packet)
                self._next_seq += 1
                self._drain()
                self._arm_wait()
                return True, "delivered"

            if len(self._buffer) >= self.max_buffer:
                return self._handle_full(packet, seq)

            self._stats["unique"] += 1
            self._buffer[seq] = packet
            self._stats["max_buffer_seen"] = max(
                self._stats["max_buffer_seen"], len(self._buffer))
            self._event("info", "buffered",
                        f"seq {seq} 先到，等待缺号 {self._next_seq}")
            self._arm_wait()
            return True, "buffered"

    def _handle_full(self, packet: dict, seq: int) -> tuple[bool, str]:
        cap = self.max_buffer
        if self.overflow_policy == "drop":
            self._stats["dropped_full"] += 1
            self._event(
                "warn", "buffer_full_drop",
                f"缓冲已满（{cap} 条），seq {seq} 按策略丢弃；"
                f"仍在等待缺号 {self._next_seq}")
            return False, "buffer_full_drop"

        # skip：把最小的待处理序号当成新的续传点，提前跳号。
        # 若 due 恰已到期（常见于 0 缓冲 + 到期后新报文），本轮按原策略应判丢包。
        self._stats["skips_full"] += 1
        target = min(min(self._buffer), seq)
        if target > self._next_seq:
            self._record_gap(self._next_seq, target - 1)
        gap_desc = self._last_gap_desc() if target > self._next_seq else ""
        self._event(
            "warn", "buffer_full_skip",
            f"缓冲已满（{cap} 条），提前跳号：{gap_desc}"
            f"从 seq {target} 继续；触发报文 seq {seq}")
        self._stats["unique"] += 1
        self._next_seq = target
        self._waiting = False
        self._wait_deadline = None

        if target == seq:
            # 新报文本身就是最小待处理项，无需入缓冲即可交付。
            self._deliver(packet)
            self._next_seq += 1
        else:
            # 最小待处理项在缓冲中：先腾出一个位置，再接受新报文。
            self._drain()
            if seq >= self._next_seq and seq not in self._buffer:
                self._buffer[seq] = packet
                self._stats["max_buffer_seen"] = max(
                    self._stats["max_buffer_seen"], len(self._buffer))
                if seq == self._next_seq:
                    self._drain()
        self._arm_wait()
        return True, "buffer_full_skip"

    # ---------------------------------------------------------------- 交付
    def _deliver(self, packet: dict) -> None:
        forwarded = dict(packet)
        forwarded["forwarded_at"] = self._wall_clock()
        try:
            self._sink(forwarded)
        except Exception as exc:  # 下游发送失败不能让转发核心崩溃
            self._stats["send_failures"] += 1
            self._event("error", "send_failed", f"seq {packet.get('seq')} 发送失败：{exc}")
            return
        self._stats["delivered"] += 1
        self._event("ok", "delivered", f"已转发 seq {packet.get('seq')}")

    def _drain(self) -> None:
        while self._next_seq in self._buffer:
            packet = self._buffer.pop(self._next_seq)
            self._deliver(packet)
            self._next_seq += 1

    # ---------------------------------------------------------------- 等待
    def _arm_wait(self) -> None:
        if not self._buffer:
            self._waiting = False
            self._wait_deadline = None
            return
        if self._next_seq in self._buffer:  # 防御：_drain 后不应出现
            return
        # 同一等待区间不重复记事件：新报文先到时只补缓冲，不重置也不重报。
        if self._waiting:
            return
        self._waiting = True
        self._wait_deadline = self._clock() + self.gap_timeout
        self._event(
            "info", "waiting",
            f"等待缺号 {self._next_seq}，时限 {self.gap_timeout * 1000:.0f} ms")

    def tick(self) -> bool:
        with self._lock:
            return self._expire_due()

    def wait_remaining(self) -> float | None:
        """距最近一次缺号等待到期还有多少秒；无等待时返回 None。

        收发调度据此决定休眠时长：没有待等缺号就阻塞，有则按剩余时限唤醒。
        """
        with self._lock:
            if not self._waiting or self._wait_deadline is None:
                return None
            return max(0.0, self._wait_deadline - self._clock())

    def _expire_due(self) -> bool:
        if not self._waiting or not self._buffer or self._wait_deadline is None:
            return False
        if self._clock() < self._wait_deadline:
            return False
        target = min(self._buffer)
        self._record_gap(self._next_seq, target - 1)
        self._event(
            "warn", "gap_timeout",
            f"等待 {self.gap_timeout * 1000:.0f} ms 超时：{self._last_gap_desc()}"
            f"从 seq {target} 继续转发")
        self._next_seq = target
        self._waiting = False
        self._wait_deadline = None
        self._drain()
        self._arm_wait()
        return True

    def _record_gap(self, start: int, end: int) -> None:
        if end < start:
            return
        if self._gaps and self._gaps[-1][1] + 1 == start:
            self._gaps[-1][1] = end
        else:
            self._gaps.append([start, end])
        self._stats["missing"] += end - start + 1
        self._stats["gap_events"] += 1

    def _last_gap_desc(self) -> str:
        if not self._gaps:
            return ""
        start, end = self._gaps[-1]
        label = str(start) if start == end else f"{start}–{end}"
        return f"记录缺号 {label}，"

    def _in_gaps(self, seq: int) -> bool:
        return any(start <= seq <= end for start, end in self._gaps)

    # ---------------------------------------------------------------- 快照
    def snapshot(self) -> dict:
        with self._lock:
            self._expire_due()
            now = self._clock()
            pending = [
                {"seq": seq, "path": pkt.get("path"),
                 "received_at": pkt.get("received_at"),
                 "payload": pkt.get("payload")}
                for seq, pkt in sorted(self._buffer.items())
            ]
            remaining_ms = None
            if self._waiting and self._wait_deadline is not None:
                remaining_ms = max(0, round((self._wait_deadline - now) * 1000))
            return {
                "round": self._round,
                "active": self._active,
                "config": {
                    "max_buffer": self.max_buffer,
                    "gap_timeout_ms": round(self.gap_timeout * 1000),
                    "overflow_policy": self.overflow_policy,
                },
                "expected": self._next_seq,
                "pending": pending,
                "buffer_size": len(self._buffer),
                "gaps": [{"start": s, "end": e} for s, e in self._gaps],
                "waiting": {
                    "active": self._waiting,
                    "remaining_ms": remaining_ms,
                    "timeout_ms": round(self.gap_timeout * 1000),
                },
                "stats": dict(self._stats),
                "history": list(self._history),
                "events": list(self._events),
            }

    def clear_events(self) -> None:
        with self._lock:
            self._events.clear()

    def note(self, level: str, kind: str, text: str) -> None:
        """给装配层记录页面上可见的事件（如坏报文）。"""
        with self._lock:
            self._event(level, kind, text)

    def round_state(self) -> tuple[bool, int]:
        with self._lock:
            return self._active, self._round

    @staticmethod
    def _blank_stats() -> dict:
        return {
            "received": 0,
            "unique": 0,
            "delivered": 0,
            "duplicates": 0,
            "late": 0,
            "dropped_full": 0,
            "skips_full": 0,
            "missing": 0,
            "gap_events": 0,
            "send_failures": 0,
            "max_buffer_seen": 0,
        }

    def _event(self, level: str, kind: str, text: str) -> None:
        self._events.append({
            "ts": round(self._wall_clock(), 3),
            "level": level,
            "kind": kind,
            "text": text,
        })
