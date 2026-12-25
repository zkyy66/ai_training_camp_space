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


class AnthropicMessagesAdapter:
    # 适配 Anthropic Messages API：顶层 system、必填 max_tokens、output_format、text_delta 事件流。
    protocol: ProtocolType = "anthropic_messages"
    DEFAULT_MAX_TOKENS = 4096

    def _headers(self, config: "ModelConfig") -> dict[str, str]:
        return {
            "x-api-key": get_api_key(config),
            "anthropic-version": "2023-06-01",
            "Content-Type": "application/json",
        }

    def _endpoint(self, config: "ModelConfig") -> str:
        return f"{config.base_url.rstrip('/')}/anthropic/v1/messages"

    @staticmethod
    def _split_system(messages: list[PromptMessage]) -> tuple[str, list[dict[str, Any]]]:
        system_parts = [message.content for message in messages if message.role == "system"]
        chat = [message.model_dump() for message in messages if message.role != "system"]
        return "\n".join(system_parts), chat

    def _payload(
        self,
        config: "ModelConfig",
        messages: list[PromptMessage],
        response_schema: dict[str, Any] | None,
        stream: bool,
    ) -> dict[str, Any]:
        system_text, chat = self._split_system(messages)
        payload: dict[str, Any] = {
            "model": config.provider_model,
            "max_tokens": self.DEFAULT_MAX_TOKENS,
            "messages": chat,
        }
        if system_text:
            payload["system"] = system_text
        if response_schema is not None:
            payload["output_format"] = {"type": "json_schema", "schema": response_schema}
            constraint = schema_constraint(response_schema)
            payload["system"] = f"{system_text}\n{constraint}" if system_text else constraint
        if stream:
            payload["stream"] = True
        return payload

    @staticmethod
    def _extract_text(data: dict[str, Any]) -> str:
        # 只取 type=text，跳过 thinking 块。
        return "".join(
            content.get("text", "")
            for content in data.get("content", [])
            if content.get("type") == "text"
        )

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
        raw_usage = data.get("usage") or {}
        return self._extract_text(data), usage_from_tokens(
            raw_usage.get("input_tokens"), raw_usage.get("output_tokens")
        )

    async def stream(
        self,
        config: "ModelConfig",
        messages: list[PromptMessage],
        timeout_seconds: float,
    ) -> AsyncIterator[StreamResult]:
        timer = FirstTokenTimer()
        input_tokens = 0
        output_tokens = 0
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
            if event_type == "message_start":
                raw_usage = event.get("message", {}).get("usage") or {}
                input_tokens = raw_usage.get("input_tokens") or 0
            elif event_type == "content_block_delta":
                delta = event.get("delta") or {}
                if delta.get("type") == "text_delta" and delta.get("text"):
                    timer.mark()
                    yield StreamResult(delta=delta["text"])
            elif event_type == "message_delta":
                raw_usage = event.get("usage") or {}
                output_tokens = raw_usage.get("output_tokens") or output_tokens
                if raw_usage.get("input_tokens"):
                    input_tokens = raw_usage["input_tokens"]
            elif event_type == "error":
                error_obj = event.get("error") or {}
                raise UpstreamError(
                    "upstream_stream_failed",
                    error_obj.get("message", "上游流式响应失败"),
                    502,
                    True,
                )
        yield StreamResult(
            usage=usage_from_tokens(input_tokens, output_tokens),
            first_token_latency_ms=timer.first_token_latency_ms,
        )


register_provider("anthropic_messages", AnthropicMessagesAdapter)
