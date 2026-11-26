"""采样轮次并发限制器。

背景
----
值班员批量调用 ``/api/v1/inspect`` 时，长间隔巡检会占着工作线程；临时
发起的零间隔巡检也只能排队。本模块给单个服务进程提供一个**可配置的并发
上限**，限制"同时读 /proc 的采样轮数"，而不是限制请求数：

- 每个请求最多两轮采样，**只有真正在读 /proc 的那一轮**占用一个名额；
- 首轮读完（间隔等待开始）即释放名额，间隔期间该请求既不占采样名额，
  也不占线程池工作线程（等待发生在事件循环里）；
- 名额由事件循环侧的 ``asyncio.Semaphore`` 排队，因此请求协程在等名额
  期间被取消（服务发现客户端断开）时会立刻离开队列，不会拿到名额；
- 已经开始读 /proc 的轮次不可中断：读取在线程中跑完，结束后才由线程
  归还名额，避免在半轮读取中途放开并发上限。

名额的"申请"与"归还"刻意分离在两侧：

- 申请在事件循环协程里完成（``Semaphore.acquire``），排队可被取消；
- 归还在线程工作函数里完成（``call_soon_threadsafe`` 触发
  ``Semaphore.release``），保证读 /proc 期间协程即便被取消也不会提前
  归还名额。
"""

from __future__ import annotations

import asyncio
from typing import Any, Callable

from anyio import to_thread


class SamplingRoundLimiter:
    """按"采样轮"计数的进程内并发限制器。

    Parameters
    ----------
    max_rounds:
        同一时刻允许并行读 /proc 的采样轮数上限，必须 >= 1。
    """

    def __init__(self, max_rounds: int) -> None:
        if max_rounds < 1:
            raise ValueError("max_rounds must be >= 1")
        self.max_rounds = max_rounds
        # 信号量绑定在首次使用它的事件循环上；FastAPI lifespan 中构造，
        # 与应用的事件循环同生命周期。
        self._semaphore = asyncio.Semaphore(max_rounds)

    async def run_round(
        self, func: Callable[..., Any], *args: Any, **kwargs: Any
    ) -> Any:
        """在占用一个采样名额的前提下，于线程中执行一轮 /proc 读取。

        - 等名额期间协程被取消：直接退出排队，绝不占用名额；
        - 读取期间协程被取消：等待线程中的读取跑完（名额在线程结束时
          才归还），再向调用方抛出取消异常。
        """
        await self._semaphore.acquire()
        # 工作线程内没有运行中的事件循环，必须在协程侧先捕获
        loop = asyncio.get_running_loop()

        def _release_then_run() -> Any:
            # 名额只能在这一轮 /proc 读取真正结束后释放，所以释放动作
            # 放在线程工作函数的 finally 里，而不是协程侧的 finally。
            try:
                return func(*args, **kwargs)
            finally:
                try:
                    loop.call_soon_threadsafe(self._semaphore.release)
                except RuntimeError:
                    # 事件循环已关闭（进程退出等极端情况）：进程级名额
                    # 随之销毁，无人再排队，直接兜底释放以免死锁告警。
                    self._semaphore.release()

        # abandon_on_cancel=True：协程被取消时不等待线程，但线程仍会把
        # 这一轮 /proc 读完并在结束时归还名额（见上面的 finally）。
        return await to_thread.run_sync(
            _release_then_run, abandon_on_cancel=True
        )
