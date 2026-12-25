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


async def backoff(attempt: int) -> None:
    delay = BASE_DELAY * (2 ** (attempt - 1)) + random.uniform(0, 0.1)
    await asyncio.sleep(delay)


async def retry_call(fn: Callable[[], Awaitable[T]]) -> tuple[T, int]:
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            return await fn(), attempt
        except Exception as exc:
            if attempt >= MAX_ATTEMPTS or not is_retryable(exc):
                raise
            await backoff(attempt)
    raise RuntimeError("retry_call unreachable")
