from collections.abc import AsyncIterator
from typing import TYPE_CHECKING, Any
from model.schemas import PromptMessage, Usage
from service.adapters.base import ProtocolType, StreamResult, UpstreamError
from service.adapters.common import (
    FirstTokenTimer,
    get_api_key,
    parse_sse_json,
    post_json,
    schema_constraint,
    stream_sse,
    usage_from_tokens,
)
from service.adapters.factory import register_provider

if TYPE_CHECKING:
    from model.config import ModelConfig


class OpenAIResponsesAdapter:
    # 适配 OpenAI Responses API：input 入参、text.format 结构化输出、output_text 事件流。
    protocol: ProtocolType = "openai_responses"

    def _headers(self, config: "ModelConfig") -> dict[str, str]:
        return {
            "Authorization": f"Bearer {get_api_key(config)}",
            "Content-Type": "application/json",
        }

    def _endpoint(self, config: "ModelConfig") -> str:
        return f"{config.base_url.rstrip('/')}/responses"

    def _payload(
        self,
        config: "ModelConfig",
        messages: list[PromptMessage],
        response_schema: dict[str, Any] | None,
        stream: bool,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "model": config.provider_model,
            "input": [message.model_dump() for message in messages],
        }
        if response_schema is not None:
            payload["text"] = {
                "format": {
                    "type": "json_schema",
                    "name": "agent_response",
                    "strict": True,
                    "schema": response_schema,
                }
            }
            payload["instructions"] = schema_constraint(response_schema)
        if stream:
            payload["stream"] = True
        return payload

    @staticmethod
    def _extract_text(data: dict[str, Any]) -> str:
        # 只取 message/output_text，跳过 reasoning 块。
        parts: list[str] = []
        for item in data.get("output", []):
            if item.get("type") != "message":
                continue
            for content in item.get("content", []):
                if content.get("type") == "output_text":
                    parts.append(content.get("text", ""))
        return "".join(parts)

    @staticmethod
    def _extract_usage(raw: dict[str, Any] | None) -> Usage:
        raw = raw or {}
        return usage_from_tokens(raw.get("input_tokens"), raw.get("output_tokens"))

    async def complete(
        self,
        config: "ModelConfig",
        messages: list[PromptMessage],
        timeout_seconds: float,
        response_schema: dict[str, Any] | None,
    ) -> tuple[str, Usage]:
        data = await post_json(
            self._endpoint(config),
            self._headers(config),
            self._payload(config, messages, response_schema, False),
            timeout_seconds,
        )
        return self._extract_text(data), self._extract_usage(data.get("usage"))

    async def stream(
        self,
        config: "ModelConfig",
        messages: list[PromptMessage],
        timeout_seconds: float,
    ) -> AsyncIterator[StreamResult]:
        timer = FirstTokenTimer()
        usage: Usage | None = None
        async for _, raw in stream_sse(
            self._endpoint(config),
            self._headers(config),
            self._payload(config, messages, None, True),
            timeout_seconds,
        ):
            event = parse_sse_json(raw)
            if event is None:
                continue
            event_type = event.get("type")
            if event_type == "response.output_text.delta":
                delta = event.get("delta")
                if delta:
                    timer.mark()
                    yield StreamResult(delta=delta)
            elif event_type == "response.completed":
                usage = self._extract_usage(event.get("response", {}).get("usage"))
            elif event_type == "response.failed":
                error_obj = event.get("response", {}).get("error") or {}
                raise UpstreamError(
                    "upstream_stream_failed",
                    error_obj.get("message", "上游流式响应失败"),
                    502,
                    True,
                )
        yield StreamResult(usage=usage, first_token_latency_ms=timer.first_token_latency_ms)


register_provider("openai_responses", OpenAIResponsesAdapter)
