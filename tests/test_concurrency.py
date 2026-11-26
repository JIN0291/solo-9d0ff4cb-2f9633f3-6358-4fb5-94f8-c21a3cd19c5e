"""采样轮次并发限制器的单元测试（不依赖 HTTP，直接在事件循环里验证）。"""

from __future__ import annotations

import asyncio
import threading

import pytest

from app.concurrency import SamplingRoundLimiter


def test_invalid_limit_rejected():
    with pytest.raises(ValueError):
        SamplingRoundLimiter(0)


def test_interval_releases_slot_for_other_request():
    """上限 1：首轮读完释放名额，等待第二轮的请求把名额让给后来者。"""
    limiter = SamplingRoundLimiter(max_rounds=1)
    events = []
    lock = threading.Lock()

    def mark(name: str) -> None:
        with lock:
            events.append((name, threading.current_thread().name))

    def round_job(tag: str, hold: float = 0.05) -> str:
        mark(f"{tag}:start")
        if hold:
            time.sleep(hold)
        mark(f"{tag}:end")
        return tag

    async def scenario():
        # 请求 A：两轮，中间有"间隔"（在测试里体现为让出事件循环控制权）
        async def request_a():
            r1 = await limiter.run_round(round_job, "A1")
            # 首轮结束，名额已在线程里释放；模拟间隔期间让出控制权
            await asyncio.sleep(0.15)
            r2 = await limiter.run_round(round_job, "A2")
            return r1, r2

        async def request_b():
            # 等 A 的首轮读完、名额释放后再申请
            await asyncio.sleep(0.02)
            return await limiter.run_round(round_job, "B1")

        a_task = asyncio.ensure_future(request_a())
        b_task = asyncio.ensure_future(request_b())
        a_result, b_result = await asyncio.gather(a_task, b_task)
        return a_result, b_result

    import time

    a_result, b_result = asyncio.run(scenario())
    assert a_result == ("A1", "A2")
    assert b_result == "B1"

    # 任意两轮 /proc 读取都不得重叠（上限 1 的硬保证）
    starts = {name for name, _ in events if name.endswith(":start")}
    assert starts == {"A1:start", "A2:start", "B1:start"}
    order = [name for name, _ in events]
    assert order.index("A1:end") < order.index("B1:start")
    assert order.index("B1:end") < order.index("A2:start")


def test_cancel_while_queuing_never_takes_slot():
    """等名额期间被取消：立刻离开队列，绝不占用名额，下一个请求不被挡住。"""
    limiter = SamplingRoundLimiter(max_rounds=1)
    holder_finished = threading.Event()

    def slow_round():
        holder_finished.wait(5)
        return "holder"

    async def scenario():
        holder = asyncio.ensure_future(limiter.run_round(slow_round))
        # 确保 holder 已拿到名额并在线程里运行
        await asyncio.sleep(0.05)

        queued = asyncio.ensure_future(limiter.run_round(lambda: "queued"))
        await asyncio.sleep(0.05)  # 确保 queued 已在信号量队列里
        queued.cancel()
        with pytest.raises(asyncio.CancelledError):
            await queued

        # 名额仍被 holder 占着；holder 结束后新请求必须立刻拿到名额
        assert not holder.done()
        holder_finished.set()
        assert await holder == "holder"

        got = await limiter.run_round(lambda: "next")
        assert got == "next"

    asyncio.run(scenario())


def test_cancel_during_read_keeps_slot_until_round_finishes():
    """正在读的轮次被取消：读取跑完、名额在线程结束时才释放。"""
    limiter = SamplingRoundLimiter(max_rounds=1)
    read_started = threading.Event()
    release_read = threading.Event()
    read_finished = threading.Event()

    def slow_round():
        read_started.set()
        release_read.wait(5)
        read_finished.set()
        return "done"

    async def scenario():
        reading = asyncio.ensure_future(limiter.run_round(slow_round))
        await asyncio.to_thread(read_started.wait, 2)

        # 协程侧取消（模拟客户端断开），但线程里的读取必须跑完
        reading.cancel()
        with pytest.raises(asyncio.CancelledError):
            await reading
        assert not read_finished.is_set()

        # 名额尚未释放：下一轮申请只能排队
        next_round = asyncio.ensure_future(
            limiter.run_round(lambda: "after")
        )
        await asyncio.sleep(0.1)
        assert not next_round.done()

        release_read.set()
        assert await next_round == "after"
        assert read_finished.is_set()

    asyncio.run(scenario())
