"""Flask 转发演练页：配置、发样例、查下游实收。"""
from __future__ import annotations

import os
import sys

from flask import Flask, jsonify, render_template, request

from forwarder import ConfigError
from udp_demo import SendError, UdpDemo, from_env

MAX_SEQ_BATCH = 50


def create_app(demo: UdpDemo | None = None) -> Flask:
    app = Flask(__name__)
    app.config["JSON_AS_ASCII"] = False
    app.config["DEMO"] = demo if demo is not None else from_env()
    if demo is None:
        app.config["DEMO"].start()

    def _json_error(message: str, status: int = 400):
        return jsonify({"ok": False, "error": message}), status

    def _payload() -> dict:
        if request.is_json:
            data = request.get_json(silent=True)
            return data if isinstance(data, dict) else {}
        return request.form.to_dict()

    @app.get("/")
    def index():
        return render_template("index.html", max_seq_batch=MAX_SEQ_BATCH)

    @app.get("/api/state")
    def state():
        return jsonify({"ok": True, "state": app.config["DEMO"].snapshot()})

    @app.post("/api/config")
    def config():
        data = _payload()
        kwargs = {}
        if "max_buffer" in data and data["max_buffer"] not in ("", None):
            try:
                kwargs["max_buffer"] = int(data["max_buffer"])
            except (TypeError, ValueError, OverflowError):
                return _json_error("缓冲条数必须是整数")
        if "gap_timeout_ms" in data and data["gap_timeout_ms"] not in ("", None):
            try:
                ms = float(data["gap_timeout_ms"])
            except (TypeError, ValueError):
                return _json_error("缺号等待时限必须是数字毫秒")
            kwargs["gap_timeout"] = ms / 1000.0
        if "overflow_policy" in data and data["overflow_policy"] not in ("", None):
            kwargs["overflow_policy"] = str(data["overflow_policy"]).strip()
        if not kwargs:
            return _json_error("没有可更新的配置项")
        try:
            app.config["DEMO"].configure(**kwargs)
        except ConfigError as exc:
            return _json_error(str(exc))
        return jsonify({"ok": True, "state": app.config["DEMO"].snapshot()})

    @app.post("/api/round/start")
    def round_start():
        round_no = app.config["DEMO"].begin_round()
        return jsonify({"ok": True, "round": round_no,
                        "state": app.config["DEMO"].snapshot()})

    @app.post("/api/round/end")
    def round_end():
        summary = app.config["DEMO"].end_round()
        return jsonify({"ok": True, "summary": summary,
                        "state": app.config["DEMO"].snapshot()})

    @app.post("/api/send")
    def send():
        data = _payload()
        path = str(data.get("path", "")).strip().upper()
        raw_seqs = data.get("seqs", "")
        payload = str(data.get("payload", "")).strip()
        try:
            round_no = None if data.get("round") in (None, "") else int(data["round"])
        except (TypeError, ValueError, OverflowError):
            return _json_error("轮次编号必须是整数")
        try:
            seqs = parse_seqs(raw_seqs)
        except SendError as exc:
            return _json_error(str(exc))
        try:
            results = app.config["DEMO"].send_samples(
                path, seqs, payload or None, round_no)
        except SendError as exc:
            return _json_error(str(exc))
        failed = [r for r in results if not r["ok"]]
        return jsonify({"ok": True, "sent": results, "failed": failed,
                        "state": app.config["DEMO"].snapshot()})

    @app.post("/api/events/clear")
    def events_clear():
        app.config["DEMO"].core.clear_events()
        return jsonify({"ok": True})

    @app.post("/api/demo/reset")
    def demo_reset():
        app.config["DEMO"].reset_demo()
        return jsonify({"ok": True, "state": app.config["DEMO"].snapshot()})

    return app


def parse_seqs(raw) -> list[int]:
    """接受 "1,3,5" 或 "1-5" 混合写法，返回去重后的序号列表。"""
    if isinstance(raw, (int, list)):
        items = raw if isinstance(raw, list) else [raw]
    else:
        items = [part for part in str(raw).replace("，", ",").split(",")]
    seqs: list[int] = []
    for item in items:
        if isinstance(item, int) and not isinstance(item, bool):
            seqs.append(item)
            continue
        token = str(item).strip()
        if not token:
            continue
        if "-" in token[1:]:  # 支持 "3-5"；负号不可能出现在合法序号中
            head, _, tail = token.partition("-")
            try:
                start, end = int(head), int(tail)
            except ValueError:
                raise SendError(f"无法解析序号范围：{token!r}")
            if start > end:
                start, end = end, start
            if end - start + 1 > MAX_SEQ_BATCH:
                raise SendError(f"序号范围 {token} 超过单批上限 {MAX_SEQ_BATCH}")
            seqs.extend(range(start, end + 1))
        else:
            try:
                seqs.append(int(token))
            except ValueError:
                raise SendError(f"无法解析序号：{token!r}")
    if not seqs:
        raise SendError("请填写至少一个序号")
    if len(seqs) > MAX_SEQ_BATCH:
        raise SendError(f"单批最多发送 {MAX_SEQ_BATCH} 个序号")
    for seq in seqs:
        if seq < 1:
            raise SendError("序号必须大于 0")
    return seqs


def main() -> int:
    try:
        demo = from_env()
    except OSError as exc:
        print(f"UDP 端口绑定失败：{exc}", file=sys.stderr)
        return 2
    except ValueError as exc:
        print(f"UDP 配置不合法：{exc}", file=sys.stderr)
        return 2
    app = create_app(demo)
    demo.start()  # create_app 只在自建 demo 时启动，外部传入时由这里启动
    host = os.environ.get("WEB_HOST", "0.0.0.0")
    port = int(os.environ.get("WEB_PORT", "8080"))
    print(f"转发演练页: http://{host}:{port}", flush=True)
    print(f"UDP 接收 {demo.recv_addr[0]}:{demo.recv_addr[1]} -> "
          f"下游 {demo.forward_addr[0]}:{demo.forward_addr[1]}", flush=True)
    try:
        app.run(host=host, port=port, threaded=True, use_reloader=False)
    finally:
        demo.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
