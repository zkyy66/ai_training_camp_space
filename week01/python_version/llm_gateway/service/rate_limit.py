import asyncio
import math
import os
import time
from collections import defaultdict, deque
from collections.abc import Callable
from model.schemas import GatewayError

# 滑动窗口长度可配置（GATEWAY_RATE_WINDOW_SECONDS），默认 60 秒；
# 验收脚本用短窗口验证「超限后窗口结束可恢复」。
DEFAULT_WINDOW_SECONDS = float(os.getenv("GATEWAY_RATE_WINDOW_SECONDS", "60"))


class ModelRateLimiter:
    # 按模型独立维护滑动窗口，网关入口扣减一次，重试不重复计数。
    def __init__(
        self,
        window_seconds: float = DEFAULT_WINDOW_SECONDS,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.window_seconds = window_seconds
        self._clock = clock
        self._hits: dict[str, deque[float]] = defaultdict(deque)
        self._lock = asyncio.Lock()

    async def acquire(self, model_key: str, rpm: int) -> None:
        async with self._lock:
            now = self._clock()
            window = self._hits[model_key]
            window_seconds = self.window_seconds
            while window and now - window[0] >= window_seconds:
                window.popleft()
            if len(window) >= rpm:
                retry_after = max(1, math.ceil(window_seconds - (now - window[0])))
                raise GatewayError(
                    "rate_limited",
                    f"模型 {model_key} 超过限流阈值 {rpm} RPM",
                    429,
                    retry_after=retry_after,
                )
            window.append(now)


rate_limiter = ModelRateLimiter()
