import json
import logging
import time
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Any
from uuid import uuid4
from jsonschema import ValidationError as JsonSchemaError
from jsonschema import validate
from model.schemas import GatewayError, LLMRequest, LLMResponse, PromptMessage, Usage
from model.config import ModelConfig, validate_model
from service.adapters import Provider, StreamResult, get_provider
from service.prompt_service import build_messages
from service.rate_limit import rate_limiter
from service.retry import MAX_ATTEMPTS, backoff, is_retryable, retry_call
from service.trace_service import record_trace

logger = logging.getLogger("llm_gateway")


def _failed_trace(
    request_id: str,
    request: LLMRequest,
    actual_model: str | None,
    protocol: str | None,
    started: float,
    attempts: int,
    code: str,
    usage: Usage,
) -> None:
    record_trace(
        request_id,
        request.model,
        actual_model,
        request.prompt,
        usage,
        int((time.perf_counter() - started) * 1000),
        attempts,
        "failed",
        code,
        protocol=protocol,
    )


async def call_with_fallback(request: LLMRequest) -> LLMResponse:
    requested_model = request.model
    request_id = str(uuid4())
    started = time.perf_counter()
    attempts = 0
    config: ModelConfig | None = None
    usage = Usage.unknown()
    try:
        config = validate_model(requested_model, request.response_schema)
        await rate_limiter.acquire(requested_model, config.rpm)
        messages = build_messages(request)
        provider = get_provider(config)
        (content, usage), attempts = await retry_call(
            lambda: provider.complete(config, messages, request.timeout_seconds, request.response_schema)
        )
        parsed: dict[str, Any] | list[Any] | None = None
        if request.response_schema is not None:
            try:
                parsed = json.loads(content)
                validate(instance=parsed, schema=request.response_schema)
            except json.JSONDecodeError as exc:
                raise GatewayError("invalid_json", "模型没有返回合法 JSON") from exc
            except JsonSchemaError as exc:
                raise GatewayError("schema_validation_failed", "模型结果不符合 response_schema") from exc
    except GatewayError as exc:
        # retry_call 把真实尝试次数挂在异常上；结构化校验失败沿用成功调用的 attempts 与 usage。
        failed_attempts = getattr(exc, "attempts", attempts)
        _failed_trace(
            request_id,
            request,
            requested_model,
            config.protocol if config else None,
            started,
            failed_attempts,
            exc.code,
            usage,
        )
        raise

    response = LLMResponse(
        request_id=request_id,
        model=requested_model,
        content=content,
        parsed=parsed,
        usage=usage,
        latency_ms=int((time.perf_counter() - started) * 1000),
        attempts=attempts,
    )
    record_trace(
        request_id, requested_model, requested_model, request.prompt,
        usage, response.latency_ms, attempts, "success",
        first_token_latency_ms=None, protocol=config.protocol,
    )
    return response


def encode_sse(event: dict[str, Any]) -> str:
    return f"data: {json.dumps(event, ensure_ascii=False)}\n\n"


@dataclass(frozen=True)
class StreamSession:
    # 预检通过后的流式调用上下文；响应头在第一次迭代 events() 时才写出。
    request_id: str
    started: float
    request: LLMRequest
    config: ModelConfig
    messages: list[PromptMessage]
    provider: Provider

    async def events(self) -> AsyncIterator[str]:
        # 首块前可指数退避重试；首块后仅发送流内错误，避免文本重复。
        request = self.request
        config = self.config
        attempts = 0
        emitted = False
        last_error: Exception | None = None
        last_usage = Usage.unknown()
        while attempts < MAX_ATTEMPTS:
            attempts += 1
            final: StreamResult | None = None
            try:
                async for result in self.provider.stream(config, self.messages, request.timeout_seconds):
                    if result.delta:
                        emitted = True
                        yield encode_sse({"type": "content.delta", "delta": result.delta})
                    elif result.usage is not None or result.first_token_latency_ms is not None:
                        final = result
                usage = final.usage if final is not None and final.usage is not None else Usage.unknown()
                ttft_ms = final.first_token_latency_ms if final is not None else None
                record_trace(
                    self.request_id, request.model, request.model, request.prompt,
                    usage, int((time.perf_counter() - self.started) * 1000), attempts, "success",
                    first_token_latency_ms=ttft_ms, protocol=config.protocol,
                )
                yield encode_sse({
                    "type": "response.completed",
                    "model": request.model,
                    "usage": usage.model_dump(),
                    "first_token_latency_ms": ttft_ms,
                })
                return
            except Exception as exc:
                last_error = exc
                partial = getattr(exc, "usage", None)
                if isinstance(partial, Usage):
                    last_usage = partial
                if emitted or not is_retryable(exc) or attempts >= MAX_ATTEMPTS:
                    break
                await backoff(attempts)

        error_code = last_error.code if isinstance(last_error, GatewayError) else "upstream_stream_failed"
        error_message = last_error.message if isinstance(last_error, GatewayError) else "upstream_stream_failed"
        logger.exception("upstream stream failed", exc_info=last_error)
        _failed_trace(
            self.request_id, request, request.model, config.protocol,
            self.started, attempts, error_code, last_usage,
        )
        yield encode_sse({"type": "response.failed", "code": error_code, "error": error_message})


async def prepare_stream(request: LLMRequest) -> StreamSession:
    # 所有流式预检（模型校验、限流、模板渲染、取适配器）都在写响应头之前完成：
    # 失败时抛出 GatewayError，由 FastAPI 统一异常处理器返回 HTTP 状态码 + JSON 错误体
    # （限流 429 带 Retry-After），而不是先回 200 再在 SSE 里报错。
    request_id = str(uuid4())
    started = time.perf_counter()
    config: ModelConfig | None = None
    try:
        if request.response_schema is not None or request.response_format is not None:
            raise GatewayError("unsupported_combination", "流式输出不支持 response_schema", 400)
        config = validate_model(request.model, None)
        await rate_limiter.acquire(request.model, config.rpm)
        messages = build_messages(request)
        provider = get_provider(config)
    except GatewayError as exc:
        _failed_trace(
            request_id, request, request.model, config.protocol if config else None,
            started, 0, exc.code, Usage.unknown(),
        )
        raise
    return StreamSession(request_id, started, request, config, messages, provider)
