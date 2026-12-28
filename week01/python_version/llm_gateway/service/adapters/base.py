from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal, Protocol
from model.schemas import GatewayError, PromptMessage, Usage

if TYPE_CHECKING:
    from model.config import ModelConfig

ProtocolType = Literal["openai_responses", "anthropic_messages"]


@dataclass(frozen=True)
class StreamResult:
    # 适配器统一流式产出：文本增量、末尾 usage 与首 Token 延迟（毫秒）。
    delta: str | None = None
    usage: Usage | None = None
    first_token_latency_ms: int | None = None


class UpstreamError(GatewayError):
    # 各协议 SDK/HTTP 异常统一归一化为此异常，retryable 供重试层判断。
    # usage 携带出错前上游已经上报的用量，失败 trace 据此记账。
    def __init__(
        self,
        code: str,
        message: str,
        status_code: int = 502,
        retryable: bool = False,
        usage: Usage | None = None,
    ) -> None:
        super().__init__(code, message, status_code)
        self.retryable = retryable
        self.usage = usage


class Provider(Protocol):
    # 规定供应商 Adapter 的统一接口，业务流程不依赖具体 SDK 或协议。
    protocol: ProtocolType

    async def complete(
        self,
        config: "ModelConfig",
        messages: list[PromptMessage],
        timeout_seconds: float,
        response_schema: dict[str, Any] | None,
    ) -> tuple[str, Usage]: ...

    async def stream(
        self,
        config: "ModelConfig",
        messages: list[PromptMessage],
        timeout_seconds: float,
    ) -> AsyncIterator[StreamResult]: ...
