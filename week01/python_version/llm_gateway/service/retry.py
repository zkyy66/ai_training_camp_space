import asyncio
import os
import random
from collections.abc import Awaitable, Callable
from typing import TypeVar
from service.adapters import UpstreamError

T = TypeVar("T")

MAX_ATTEMPTS = int(os.getenv("GATEWAY_MAX_ATTEMPTS", "3"))
BASE_DELAY = float(os.getenv("GATEWAY_RETRY_BASE_DELAY", "0.5"))


def is_retryable(exc: Exception) -> bool:
    # 仅适配器归一化后的可重试上游错误参与退避，网关自身错误（含限流 429）不重试。
    return isinstance(exc, UpstreamError) and exc.retryable


def backoff_delay(attempt: int, rng: random.Random | None = None) -> float:
    # 第 n 次失败的等待上限为 BASE_DELAY * 2^(n-1)；jitter 取值在 [cap/2, cap]，
    # 因此等待时间永远不会超过当次指数上限。
    cap = BASE_DELAY * (2 ** (attempt - 1))
    rnd = rng or random
    return rnd.uniform(cap * 0.5, cap)


async def backoff(attempt: int) -> None:
    await asyncio.sleep(backoff_delay(attempt))


async def retry_call(fn: Callable[[], Awaitable[T]]) -> tuple[T, int]:
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            return await fn(), attempt
        except Exception as exc:
            # 把实际尝试次数挂到异常上，失败 trace 才能记录真实次数而不是 0。
            setattr(exc, "attempts", attempt)
            if attempt >= MAX_ATTEMPTS or not is_retryable(exc):
                raise
            await backoff(attempt)
    raise RuntimeError("retry_call unreachable")
