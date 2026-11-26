"""API 层并发上限与客户端断开撤销测试。

覆盖：
1. 上限 1 时两个巡检的采样轮次严格串行，但间隔等待会让出名额（零间隔
   巡检可在长间隔巡检等待第二轮时完成）——走 TestClient 线程入口；
2. 间隔等待期间客户端断开：第二轮不再开读——事件循环内异步测试；
3. 排队等名额期间客户端断开：尚未开读的轮次被撤销，名额留给后续请求；
4. 正在读 /proc 时客户端断开：当轮读完才释放名额，不出现并发越限。

说明：2/3/4 涉及"请求协程被取消"。Starlette TestClient 基于 anyio
portal 把每个请求放进独立工作线程，取消跨线程任务时 portal 的关闭流程
会等待该工作线程退出，与被占满的门户线程池互相死锁，属于 TestClient
的固有限制；因此取消类用例直接在应用事件循环里用 ASGI 传输驱动，
真实 HTTP 层的断开行为另由 tests/test_live_e2e.py 端到端覆盖。
"""

from __future__ import annotations

import asyncio
import threading
import time

import pytest
from fastapi.testclient import TestClient
from starlette.requests import Request

import app.main as main_mod
from app.inspector import ProcInspector
from tests.fakeproc import FakeProc, tcp_row

CLOSE_WAIT = "08"


@pytest.fixture()
def fake_proc(tmp_path, monkeypatch):
    proc = FakeProc(str(tmp_path / "proc"))
    monkeypatch.setattr(main_mod, "PROC_ROOT", proc.root)
    return proc


@pytest.fixture()
def client(monkeypatch):
    monkeypatch.setenv("MAX_CONCURRENT_ROUNDS", "1")
    with TestClient(main_mod.app) as c:
        yield c


def _add_holder(fake_proc, pid: int = 101, inode: int = 3001):
    row = tcp_row(0, "10.0.0.2:40000", "10.0.0.1:9000", CLOSE_WAIT, inode)
    fake_proc.add_pid(pid, starttime=11, tcp_rows=[row], fds={3: inode})


# --------------------------------------------------------------------------- #
# 1. 排队/名额让出：TestClient 跨线程入口
# --------------------------------------------------------------------------- #
def test_zero_interval_request_runs_during_long_interval(client, fake_proc):
    """长间隔巡检等第二轮时，零间隔巡检借名额完整跑完。"""
    _add_holder(fake_proc, 101)
    _add_holder(fake_proc, 202, inode=3002)

    round_windows: list[tuple[str, float, float]] = []
    win_lock = threading.Lock()
    real_snapshot_round = ProcInspector.snapshot_round

    def tracked_snapshot_round(self, pids):
        start = time.monotonic()
        result = real_snapshot_round(self, pids)
        end = time.monotonic()
        with win_lock:
            round_windows.append((",".join(map(str, pids)), start, end))
        return result

    main_mod.ProcInspector.snapshot_round = tracked_snapshot_round
    try:
        long_latency: list[float] = []

        def long_request():
            t0 = time.monotonic()
            resp = client.post(
                "/api/v1/inspect",
                json={"pids": [101], "interval_seconds": 1.5},
            )
            long_latency.append(time.monotonic() - t0)
            assert resp.status_code == 200

        worker = threading.Thread(target=long_request)
        worker.start()
        time.sleep(0.4)  # 等长间隔巡检读完首轮、进入间隔等待

        t0 = time.monotonic()
        quick = client.post(
            "/api/v1/inspect",
            json={"pids": [202], "interval_seconds": 0},
        )
        quick_latency = time.monotonic() - t0
        worker.join()
    finally:
        main_mod.ProcInspector.snapshot_round = real_snapshot_round

    assert quick.status_code == 200
    assert quick.json()["pids"] == [202]
    # 零间隔巡检没有排队（名额在间隔期间已让出），应远短于长间隔
    assert quick_latency < 0.8
    assert long_latency[0] >= 1.5

    # 上限 1：四个采样轮次（每个请求两轮）两两时间窗不得重叠
    assert len(round_windows) == 4
    for i in range(len(round_windows)):
        for j in range(i + 1, len(round_windows)):
            _, s1, e1 = round_windows[i]
            _, s2, e2 = round_windows[j]
            assert e1 <= s2 or e2 <= s1, (
                f"采样轮次重叠，违反并发上限: {round_windows[i]} vs {round_windows[j]}"
            )

    # 零间隔请求的两轮都落在长间隔请求两轮之间
    long_rounds = [w for w in round_windows if w[0] == "101"]
    quick_rounds = [w for w in round_windows if w[0] == "202"]
    assert len(long_rounds) == 2 and len(quick_rounds) == 2
    assert long_rounds[0][2] < quick_rounds[0][1]
    assert quick_rounds[1][2] < long_rounds[1][1]


# --------------------------------------------------------------------------- #
# 2-4. 断开撤销：在应用事件循环内直接驱动 ASGI 调用
# --------------------------------------------------------------------------- #
class _ASGITransport:
    """最小 ASGI 传输：把一次 HTTP 调用映射成 app 的 ASGI 消息序列。

    每个请求在 ``scope["state"]["disconnected"]`` 上维护独立的断开标志，
    与真实服务器一样，断开检测不跨请求串扰。
    """

    def __init__(self, app):
        self.app = app

    async def post(
        self, path: str, body: bytes, state: dict | None = None
    ) -> dict:
        scope_state = state if state is not None else {}
        scope_state.setdefault("disconnected", False)
        scope = {
            "type": "http",
            "asgi": {"version": "3.0", "spec_version": "2.3"},
            "http_version": "1.1",
            "method": "POST",
            "scheme": "http",
            "path": path,
            "raw_path": path.encode(),
            "query_string": b"",
            "headers": [
                (b"host", b"test"),
                (b"content-type", b"application/json"),
                (b"content-length", str(len(body)).encode()),
            ],
            "client": ("127.0.0.1", 12345),
            "server": ("test", 80),
            "state": scope_state,
        }
        messages = [
            {"type": "http.request", "body": body, "more_body": False}
        ]
        responses: list[dict] = []

        async def receive():
            # 与真实服务器一致：body 取完后，断开时给 http.disconnect，
            # 未断开时持续阻塞（请求体只有一条，正常流程不会再走到这里）。
            if messages:
                return messages.pop(0)
            if scope_state["disconnected"]:
                return {"type": "http.disconnect"}
            await asyncio.Event().wait()

        async def send(message):
            responses.append(message)

        # 客户端断开类异常向上抛出（真实服务器此时连接已断，不会写响应）；
        # 其余异常在已有部分响应时保留响应，否则同样抛出
        from starlette.requests import ClientDisconnect as _CD

        try:
            await self.app(scope, receive, send)
        except _CD:
            raise
        except Exception:
            if not responses:
                raise
        status = next(
            m["status"] for m in responses if m["type"] == "http.response.start"
        )
        chunks = b"".join(
            m.get("body", b"")
            for m in responses
            if m["type"] == "http.response.body"
        )
        return {
            "status": status,
            "body": chunks,
            "state": scope_state,
        }


@pytest.fixture()
def async_app(monkeypatch):
    monkeypatch.setenv("MAX_CONCURRENT_ROUNDS", "1")
    # 不进入 lifespan 也能工作：手动给 app.state 装限制器，避免每个用例
    # 反复启停 lifespan
    main_mod.app.state.round_limiter = main_mod.SamplingRoundLimiter(1)
    return main_mod.app


def _patch_disconnect(monkeypatch):
    """按请求 scope 提供断开探针（替代真实 ASGI 的非阻塞 receive 探测）。"""

    async def fake_is_disconnected(self: Request):
        return bool(self.scope.get("state", {}).get("disconnected"))

    monkeypatch.setattr(Request, "is_disconnected", fake_is_disconnected)


def test_disconnect_during_interval_skips_second_round(
    async_app, fake_proc, monkeypatch
):
    """间隔等待期间客户端断开：第二轮采样不得开读。"""
    _add_holder(fake_proc, 101)
    started_rounds: list[int] = []
    rounds_lock = threading.Lock()
    real_snapshot_round = ProcInspector.snapshot_round

    def counting_snapshot_round(self, pids):
        with rounds_lock:
            started_rounds.append(len(started_rounds) + 1)
            round_no = started_rounds[-1]
        if round_no == 2:
            raise AssertionError("客户端已断开，第二轮不应开读")
        return real_snapshot_round(self, pids)

    monkeypatch.setattr(ProcInspector, "snapshot_round", counting_snapshot_round)
    _patch_disconnect(monkeypatch)

    async def scenario():
        transport = _ASGITransport(async_app)
        request_state = {"disconnected": False}
        task = asyncio.ensure_future(
            transport.post(
                "/api/v1/inspect",
                b'{"pids": [101], "interval_seconds": 2.0}',
                state=request_state,
            )
        )
        # 等首轮读完进入间隔
        deadline = time.monotonic() + 3
        while not started_rounds and time.monotonic() < deadline:
            await asyncio.sleep(0.02)
        assert started_rounds == [1]
        # 模拟该请求的客户端在间隔期间断开
        request_state["disconnected"] = True
        with pytest.raises(Exception):
            await task

    asyncio.run(scenario())
    time.sleep(0.1)
    assert started_rounds == [1]  # 只有首轮真正读了 /proc


def test_disconnect_while_queuing_revokes_unstarted_round(
    async_app, fake_proc, monkeypatch
):
    """名额被占时排队，排队期间断开：退出队列，名额随后可被别人使用。"""
    _add_holder(fake_proc, 101)
    _add_holder(fake_proc, 202)
    real_snapshot_round = ProcInspector.snapshot_round

    def slow_first_round(self, pids):
        if pids == [101]:
            time.sleep(0.6)  # 占住唯一名额
        return real_snapshot_round(self, pids)

    monkeypatch.setattr(ProcInspector, "snapshot_round", slow_first_round)
    _patch_disconnect(monkeypatch)

    async def scenario():
        transport = _ASGITransport(async_app)
        holder = asyncio.ensure_future(
            transport.post(
                "/api/v1/inspect", b'{"pids": [101], "interval_seconds": 0}'
            )
        )
        await asyncio.sleep(0.15)  # holder 已在读取、占着名额

        # 排队请求：直接取消它的协程，等价于排队期间客户端断开
        waiter = asyncio.ensure_future(
            transport.post(
                "/api/v1/inspect", b'{"pids": [202], "interval_seconds": 0}'
            )
        )
        await asyncio.sleep(0.1)  # 已在信号量队列里
        waiter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiter

        result = await holder  # holder 不受影响，正常完成
        assert result["status"] == 200

        # 排队者没有偷走名额：后续请求立刻拿到名额跑完
        follow_up = await transport.post(
            "/api/v1/inspect", b'{"pids": [202], "interval_seconds": 0}'
        )
        assert follow_up["status"] == 200

    asyncio.run(scenario())


def test_disconnect_during_read_waits_round_end_before_slot_release(
    async_app, fake_proc, monkeypatch
):
    """正在读 /proc 时断开：当轮读完才释放名额，全程不突破并发上限。"""
    _add_holder(fake_proc, 101)
    _add_holder(fake_proc, 202)
    real_snapshot_round = ProcInspector.snapshot_round

    in_flight = {"active": 0, "max_active": 0}
    flight_lock = threading.Lock()

    def gated_snapshot_round(self, pids):
        with flight_lock:
            in_flight["active"] += 1
            in_flight["max_active"] = max(
                in_flight["max_active"], in_flight["active"]
            )
        try:
            if pids == [101]:
                time.sleep(0.5)  # 模拟一轮较慢的 /proc 读取
            return real_snapshot_round(self, pids)
        finally:
            with flight_lock:
                in_flight["active"] -= 1

    monkeypatch.setattr(ProcInspector, "snapshot_round", gated_snapshot_round)

    async def scenario():
        transport = _ASGITransport(async_app)
        reading = asyncio.ensure_future(
            transport.post(
                "/api/v1/inspect", b'{"pids": [101], "interval_seconds": 0}'
            )
        )
        await asyncio.sleep(0.1)  # 首轮读取进行中
        # 模拟客户端断开：取消协程，但线程里的读取必须跑完
        reading.cancel()
        with pytest.raises(asyncio.CancelledError):
            await reading

        # 读取线程在协程取消后仍会跑完；随后的请求必须能拿到名额，
        # 且整个过程并发读数从未超过 1
        follow_up = await transport.post(
            "/api/v1/inspect", b'{"pids": [202], "interval_seconds": 0}'
        )
        assert follow_up["status"] == 200
        assert in_flight["max_active"] == 1

    asyncio.run(scenario())
