import asyncio
import math
import time
from collections import defaultdict, deque
from model.schemas import GatewayError


class ModelRateLimiter:
    # 按模型独立维护 60 秒滑动窗口，网关入口扣减一次，重试不重复计数。
    def __init__(self) -> None:
        self._hits: dict[str, deque[float]] = defaultdict(deque)
        self._lock = asyncio.Lock()

    async def acquire(self, model_key: str, rpm: int) -> None:
        async with self._lock:
            now = time.monotonic()
            window = self._hits[model_key]
            while window and now - window[0] >= 60.0:
                window.popleft()
            if len(window) >= rpm:
                retry_after = max(1, math.ceil(60.0 - (now - window[0])))
                raise GatewayError(
                    "rate_limited",
                    f"模型 {model_key} 超过限流阈值 {rpm} RPM",
                    429,
                    retry_after=retry_after,
                )
            window.append(now)


rate_limiter = ModelRateLimiter()
