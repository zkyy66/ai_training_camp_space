import json
import logging
import time
from uuid import uuid4
from typing import Any
from collections.abc import AsyncIterator
from jsonschema import ValidationError as JsonSchemaError
from jsonschema import validate
from model.schemas import GatewayError,LLMRequest,LLMResponse,Usage
from model.config import validate_model
from service.adapters import StreamResult,get_provider
from service.prompt_service import build_messages
from service.rate_limit import rate_limiter
from service.retry import MAX_ATTEMPTS,backoff,is_retryable,retry_call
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
) -> None:
    record_trace(
        request_id,
        request.model,
        actual_model,
        request.prompt,
        Usage(input_tokens=0, output_tokens=0),
        int((time.perf_counter() - started) * 1000),
        attempts,
        "failed",
        code,
        protocol=protocol,
    )


async def call_with_fallback(request:LLMRequest)->LLMResponse:
    requested_model = request.model
    request_id = str(uuid4())
    started = time.perf_counter()
    attempts = 0
    config = None
    try:
        config = validate_model(requested_model, request.response_schema)
        await rate_limiter.acquire(requested_model, config.rpm)
        messages = build_messages(request)
        provider = get_provider(config)
        (content, usage), attempts = await retry_call(
            lambda: provider.complete(config, messages, request.timeout_seconds, request.response_schema)
        )
        parsed: dict[str,Any] | list[Any] | None = None
        if request.response_schema is not None:
            try:
                parsed = json.loads(content)
                validate(instance=parsed, schema=request.response_schema)
            except json.JSONDecodeError as exc:
                raise GatewayError("invalid_json", "模型没有返回合法 JSON") from exc
            except JsonSchemaError as exc:
                raise GatewayError("schema_validation_failed", "模型结果不符合 response_schema") from exc
    except GatewayError as exc:
        _failed_trace(request_id, request, requested_model, config.protocol if config else None, started, attempts, exc.code)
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


def encode_sse(event:dict[str, Any]) -> str:
    return f"data: {json.dumps(event, ensure_ascii=False)}\n\n"


async def stream_with_fallback(request: LLMRequest) -> AsyncIterator[str]:
    # 首块前可指数退避重试；首块后仅发送流内错误，避免文本重复。
    request_id = str(uuid4())
    started = time.perf_counter()
    attempts = 0
    config = None
    try:
        config = validate_model(request.model, None)
        await rate_limiter.acquire(request.model, config.rpm)
        messages = build_messages(request)
        provider = get_provider(config)
    except GatewayError as exc:
        _failed_trace(request_id, request, request.model, config.protocol if config else None, started, attempts, exc.code)
        yield encode_sse({"type": "response.failed", "code": exc.code, "error": exc.message})
        return

    emitted = False
    last_error: Exception | None = None
    while attempts < MAX_ATTEMPTS:
        attempts += 1
        final: StreamResult | None = None
        try:
            async for result in provider.stream(config, messages, request.timeout_seconds):
                if result.delta:
                    emitted = True
                    yield encode_sse({"type": "content.delta", "delta": result.delta})
                elif result.usage is not None or result.first_token_latency_ms is not None:
                    final = result
            usage = final.usage if final is not None and final.usage is not None else Usage(input_tokens=0, output_tokens=0)
            ttft_ms = final.first_token_latency_ms if final is not None else None
            record_trace(
                request_id, request.model, request.model, request.prompt,
                usage, int((time.perf_counter() - started) * 1000), attempts, "success",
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
            if emitted or not is_retryable(exc) or attempts >= MAX_ATTEMPTS:
                break
            await backoff(attempts)

    error_code = last_error.code if isinstance(last_error, GatewayError) else "upstream_stream_failed"
    logger.exception("upstream stream failed", exc_info=last_error)
    _failed_trace(request_id, request, None, config.protocol, started, attempts, error_code)
    yield encode_sse({"type": "response.failed", "code": error_code, "error": "upstream_stream_failed"})
