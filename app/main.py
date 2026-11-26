"""巡检 API 服务。

端点
----
- GET  /health                       存活检查（巡检期间也能响应）
- POST /api/v1/inspect               提交 PID 列表与采样间隔，执行两轮 CLOSE_WAIT 巡检
- POST /demo/run-shared-close-wait   一键演示：多个 PID 持有同一 CLOSE_WAIT 连接
- POST /demo/run-exit-during-inspection 一键演示：巡检途中进程退出
- GET  /demo/status / DELETE /demo/cleanup  演示场景管理（转发到 sample 服务）

并发模型
--------
巡检是同步 /proc IO，放在线程池执行，事件循环不被阻塞。此外通过
``MAX_CONCURRENT_ROUNDS``（环境变量，默认 4）限制**同一时刻并行读
/proc 的采样轮数**：

- 每轮采样开始前申请一个名额，读完立刻归还——两轮之间的间隔等待不占
  名额、也不占工作线程（在事件循环中异步等待），临时请求可以插进来；
- 等名额或等间隔期间，服务发现客户端断开连接（``Request.is_disconnected``）
  会立刻撤销该请求尚未开读的轮次；
- 正在读 /proc 的轮次不可中途撤销，读完后名额才释放。

请求参数与报告字段保持不变（见 :class:`InspectRequest` 与
``InspectionResult.to_dict``）。
"""

from __future__ import annotations

import asyncio
import os
from contextlib import asynccontextmanager
from typing import List

import httpx
from fastapi import FastAPI, HTTPException, Request
from pydantic import BaseModel, Field
from starlette.requests import ClientDisconnect

from .concurrency import SamplingRoundLimiter
from .inspector import ProcInspector

SAMPLE_BASE_URL = os.environ.get("SAMPLE_BASE_URL", "http://sample:8001")
PROC_ROOT = os.environ.get("PROC_ROOT", "/proc")


def _parse_max_rounds() -> int:
    raw = os.environ.get("MAX_CONCURRENT_ROUNDS", "4")
    try:
        value = int(raw)
    except ValueError as exc:
        raise RuntimeError(
            f"MAX_CONCURRENT_ROUNDS must be a positive integer, got {raw!r}"
        ) from exc
    if value < 1:
        raise RuntimeError(
            f"MAX_CONCURRENT_ROUNDS must be >= 1, got {value}"
        )
    return value


@asynccontextmanager
async def lifespan(app: FastAPI):
    # 限制器绑定应用的事件循环，随应用同生命周期；测试中每个 TestClient
    # 都会触发一次 lifespan，因此各测试之间天然隔离。
    app.state.round_limiter = SamplingRoundLimiter(_parse_max_rounds())
    yield


app = FastAPI(
    title="CLOSE_WAIT 巡检 API",
    description=(
        "提交一组 PID 和采样间隔，从 Linux /proc 采两轮 IPv4 TCP 状态与套接字归属，"
        "输出两轮均为 CLOSE_WAIT 的连接，以及第二轮仍持有它的 PID/FD。"
        "中途退出或 PID 换代的进程列入 unconfirmable_pids。"
    ),
    version="1.1.0",
    lifespan=lifespan,
)


class InspectRequest(BaseModel):
    pids: List[int] = Field(
        ...,
        min_length=1,
        max_length=128,
        description="受查 PID 列表（自动去重，保持给定顺序）",
    )
    interval_seconds: float = Field(
        1.0, ge=0.0, le=60.0, description="两轮采样之间的间隔秒数"
    )


@app.get("/health", tags=["ops"])
def health() -> dict:
    return {"status": "ok", "proc_root": PROC_ROOT}


async def _first_done_or_disconnect(
    request: Request, work: asyncio.Future, poll_seconds: float = 0.05
) -> None:
    """让一个可等待任务与"客户端断开"竞速。

    - ``work`` 先完成：正常返回（其结果/异常已由调用方持有）；
    - 客户端先断开：取消 ``work`` 并抛出 :class:`ClientDisconnect`，
      尚未开读的轮次就此撤销；正在线程中读 /proc 的轮次会把读取跑完，
      名额在读取结束时才释放。

    断开探针按 ``poll_seconds`` 周期重试，避免快速断开恰好落在两次探针
    之间造成一个间隔周期的检测盲区；等待与 sleep 均可被取消立即打断。
    """
    while True:
        probe = asyncio.ensure_future(request.is_disconnected())
        try:
            await asyncio.wait(
                {work, probe},
                timeout=poll_seconds,
                return_when=asyncio.FIRST_COMPLETED,
            )
            if work.done():
                if not probe.done():
                    probe.cancel()
                return
            if probe.done() and probe.result():
                work.cancel()
                raise ClientDisconnect()
            # work 仍在跑且探针未报断开（探针完成或超时均可能）：
            # 让出事件循环 poll_seconds 后重新探测
        finally:
            if not probe.done():
                probe.cancel()
        await asyncio.sleep(poll_seconds)


async def _run_round(
    request: Request,
    limiter: SamplingRoundLimiter,
    inspector: ProcInspector,
    pids: List[int],
) -> dict:
    """执行一轮采样：排队等名额可被断开撤销，开读后读完才释放名额。"""
    work = asyncio.ensure_future(
        limiter.run_round(inspector.snapshot_round, pids)
    )
    await _first_done_or_disconnect(request, work)
    return work.result()


async def _wait_interval(request: Request, interval_seconds: float) -> None:
    """两轮之间的间隔等待：不占采样名额、不占工作线程，断开可提前结束。"""
    if interval_seconds <= 0:
        return
    work = asyncio.ensure_future(asyncio.sleep(interval_seconds))
    await _first_done_or_disconnect(request, work)


async def _inspect_two_rounds(
    request: Request,
    limiter: SamplingRoundLimiter,
    inspector: ProcInspector,
    pids: List[int],
    interval_seconds: float,
):
    """两轮采样主流程，供 /inspect 与演示端点共用。"""
    unique_pids = list(dict.fromkeys(pids))
    round1 = await _run_round(request, limiter, inspector, unique_pids)
    # 首轮读完即释放名额；间隔期间把线程与采样名额让给其他请求
    await _wait_interval(request, interval_seconds)
    # 客户端在间隔期间断开时，不会再申请第二轮名额
    round2 = await _run_round(request, limiter, inspector, unique_pids)
    return inspector.assemble(
        unique_pids, interval_seconds, round1, round2
    )


@app.post("/api/v1/inspect", tags=["inspect"])
async def inspect(req: InspectRequest, request: Request) -> dict:
    for pid in req.pids:
        if pid <= 0:
            raise HTTPException(status_code=422, detail=f"invalid pid: {pid}")
    inspector = ProcInspector(proc_root=PROC_ROOT)
    result = await _inspect_two_rounds(
        request,
        request.app.state.round_limiter,
        inspector,
        req.pids,
        req.interval_seconds,
    )
    return result.to_dict()


# --------------------------------------------------------------------------- #
# 演示编排：转发给 sample 容器里的场景服务，并在本服务内驱动完整巡检流程
# --------------------------------------------------------------------------- #
def _sample_client() -> httpx.AsyncClient:
    return httpx.AsyncClient(base_url=SAMPLE_BASE_URL, timeout=30.0)


class SharedDemoRequest(BaseModel):
    interval_seconds: float = Field(1.0, ge=0.0, le=60.0)
    children: int = Field(1, ge=0, le=4, description="共享连接的 fork 子进程数（不含父进程）")


class ExitDemoRequest(BaseModel):
    interval_seconds: float = Field(3.0, ge=1.0, le=30.0)
    children: int = Field(1, ge=0, le=4, description="兼容字段，退出场景不使用")


@app.post("/demo/run-shared-close-wait", tags=["demo"])
async def demo_shared_close_wait(
    req: SharedDemoRequest, request: Request
) -> dict:
    """一键：在 sample 中制造被多个 PID 同时持有的 CLOSE_WAIT 连接，再巡检。

    holder 父进程建立连接后 fork，子进程继承同一个 socket FD，
    因此同一连接（同一 inode）会出现在多个 PID 的 FD 列表里。
    """
    async with _sample_client() as client:
        setup = await client.post(
            "/scenarios/shared-close-wait",
            params={"children": req.children, "duration": 120},
        )
        setup.raise_for_status()
        scenario = setup.json()

    inspector = ProcInspector(proc_root=PROC_ROOT)
    result = await _inspect_two_rounds(
        request,
        request.app.state.round_limiter,
        inspector,
        scenario["pids"],
        req.interval_seconds,
    )
    return {"scenario": scenario, "inspection": result.to_dict()}


@app.post("/demo/run-exit-during-inspection", tags=["demo"])
async def demo_exit_during_inspection(
    req: ExitDemoRequest, request: Request
) -> dict:
    """一键：巡检途中一个持有 CLOSE_WAIT 的进程退出。

    sample 侧的待退进程阻塞等待 release 信号；本服务在两轮采样之间
    （间隔过半时）发信号让它退出，第二轮采样即发现它消失，
    进入 unconfirmable_pids，其余 PID 照常出报告。
    """
    interval = req.interval_seconds
    async with _sample_client() as client:
        setup = await client.post(
            "/scenarios/exit-during-inspection/setup"
        )
        setup.raise_for_status()
        scenario = setup.json()

        async def release_at_half_time() -> None:
            await asyncio.sleep(interval / 2.0)
            try:
                await client.post(
                    "/scenarios/exit-during-inspection/release"
                )
            except httpx.HTTPError:
                pass

        release_task = asyncio.create_task(release_at_half_time())
        try:
            inspector = ProcInspector(proc_root=PROC_ROOT)
            result = await _inspect_two_rounds(
                request,
                request.app.state.round_limiter,
                inspector,
                scenario["pids"],
                interval,
            )
        finally:
            release_task.cancel()
        return {"scenario": scenario, "inspection": result.to_dict()}


@app.get("/demo/status", tags=["demo"])
async def demo_status() -> dict:
    async with _sample_client() as client:
        resp = await client.get("/scenarios/status")
        resp.raise_for_status()
        return resp.json()


@app.delete("/demo/cleanup", tags=["demo"])
async def demo_cleanup() -> dict:
    async with _sample_client() as client:
        resp = await client.delete("/scenarios")
        resp.raise_for_status()
        return resp.json()
