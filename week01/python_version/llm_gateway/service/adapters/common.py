import json
import os
import time
from collections.abc import AsyncIterator
from typing import TYPE_CHECKING, Any
import httpx
from model.schemas import GatewayError, Usage
from service.adapters.base import UpstreamError

if TYPE_CHECKING:
    from model.config import ModelConfig


def get_api_key(config: "ModelConfig") -> str:
    api_key = os.getenv(config.api_key_env)
    if not api_key:
        raise GatewayError("gateway_misconfigured", "Gateway 模型凭据未配置", 503)
    return api_key


def normalize_http_error(exc: httpx.HTTPStatusError) -> UpstreamError:
    status = exc.response.status_code
    try:
        body = exc.response.json()
        error_obj = body.get("error") if isinstance(body, dict) else None
        message = (
            error_obj.get("message")
            if isinstance(error_obj, dict)
            else body.get("message")
            if isinstance(body, dict)
            else None
        ) or exc.response.text
    except Exception:
        message = exc.response.text
    if status == 429:
        return UpstreamError("upstream_rate_limited", f"上游限流: {message}", 429, True)
    if status >= 500:
        return UpstreamError("upstream_server_error", f"上游服务错误: {message}", 502, True)
    return UpstreamError("upstream_bad_request", f"上游请求被拒绝: {message}", status, False)


def normalize_transport_error(exc: httpx.RequestError) -> UpstreamError:
    if isinstance(exc, httpx.TimeoutException):
        return UpstreamError("upstream_timeout", "上游请求超时", 504, True)
    return UpstreamError("upstream_connection_error", f"上游连接失败: {exc}", 502, True)


async def post_json(
    url: str,
    headers: dict[str, str],
    payload: dict[str, Any],
    timeout_seconds: float,
) -> dict[str, Any]:
    try:
        async with httpx.AsyncClient(timeout=timeout_seconds) as client:
            response = await client.post(url, headers=headers, json=payload)
            response.raise_for_status()
            return response.json()
    except httpx.HTTPStatusError as exc:
        raise normalize_http_error(exc) from exc
    except httpx.RequestError as exc:
        raise normalize_transport_error(exc) from exc


async def stream_sse(
    url: str,
    headers: dict[str, str],
    payload: dict[str, Any],
    timeout_seconds: float,
) -> AsyncIterator[tuple[str | None, str]]:
    try:
        async with httpx.AsyncClient(timeout=timeout_seconds) as client:
            async with client.stream("POST", url, headers=headers, json=payload) as response:
                if response.status_code >= 400:
                    await response.aread()
                    response.raise_for_status()
                event_name: str | None = None
                data_lines: list[str] = []
                async for line in response.aiter_lines():
                    if line == "":
                        if data_lines:
                            yield event_name, "\n".join(data_lines)
                        event_name, data_lines = None, []
                    elif line.startswith("event:"):
                        event_name = line[6:].strip()
                    elif line.startswith("data:"):
                        data_lines.append(line[5:].strip())
                if data_lines:
                    yield event_name, "\n".join(data_lines)
    except httpx.HTTPStatusError as exc:
        raise normalize_http_error(exc) from exc
    except httpx.RequestError as exc:
        raise normalize_transport_error(exc) from exc


def parse_sse_json(data: str) -> dict[str, Any] | None:
    try:
        event = json.loads(data)
    except json.JSONDecodeError:
        return None
    return event if isinstance(event, dict) else None


class FirstTokenTimer:
    def __init__(self) -> None:
        self.started = time.perf_counter()
        self.first_token_latency_ms: int | None = None

    def mark(self) -> None:
        if self.first_token_latency_ms is None:
            self.first_token_latency_ms = int((time.perf_counter() - self.started) * 1000)


def usage_from_tokens(
    input_tokens: int | None,
    output_tokens: int | None,
    *,
    cached_tokens: int | None = None,
    reasoning_tokens: int | None = None,
    cache_creation_tokens: int | None = None,
) -> Usage:
    # 上游没有同时给出 input/output 时视为未上报用量，而不是上报了 0。
    if input_tokens is None or output_tokens is None:
        return Usage.unknown()
    return Usage(
        input_tokens=input_tokens,
        output_tokens=output_tokens,
        cached_tokens=cached_tokens or 0,
        reasoning_tokens=reasoning_tokens or 0,
        cache_creation_tokens=cache_creation_tokens or 0,
    )


def usage_from_responses(raw: object) -> Usage:
    # OpenAI Responses: input_tokens_details.cached_tokens / output_tokens_details.reasoning_tokens。
    if not isinstance(raw, dict):
        return Usage.unknown()
    input_details = raw.get("input_tokens_details")
    output_details = raw.get("output_tokens_details")
    return usage_from_tokens(
        raw.get("input_tokens"),
        raw.get("output_tokens"),
        cached_tokens=input_details.get("cached_tokens") if isinstance(input_details, dict) else None,
        reasoning_tokens=output_details.get("reasoning_tokens") if isinstance(output_details, dict) else None,
    )


def usage_from_anthropic(raw: object, *, known: bool | None = None) -> Usage:
    # Anthropic Messages: cache_read_input_tokens / cache_creation_input_tokens。
    if not isinstance(raw, dict):
        return Usage.unknown()
    if known is None:
        known = raw.get("input_tokens") is not None and raw.get("output_tokens") is not None
    if not known:
        return Usage.unknown()
    return Usage(
        input_tokens=raw.get("input_tokens") or 0,
        output_tokens=raw.get("output_tokens") or 0,
        cached_tokens=raw.get("cache_read_input_tokens") or 0,
        cache_creation_tokens=raw.get("cache_creation_input_tokens") or 0,
    )


def schema_constraint(response_schema: dict[str, Any]) -> str:
    # 实测 DeepSeek 两种协议的原生 json_schema 都不稳定强制字段名，补系统约束做双保险。
    return (
        "只返回一个合法 JSON 对象，字段名和类型必须严格符合下列 JSON Schema，"
        "不要使用其他键名，不要输出 Markdown 或额外文字："
        f"{json.dumps(response_schema, ensure_ascii=False)}"
    )
