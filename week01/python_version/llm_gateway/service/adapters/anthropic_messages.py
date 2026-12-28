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
    usage_from_anthropic,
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
        raw_usage = data.get("usage")
        return self._extract_text(data), usage_from_anthropic(raw_usage)

    async def stream(
        self,
        config: "ModelConfig",
        messages: list[PromptMessage],
        timeout_seconds: float,
    ) -> AsyncIterator[StreamResult]:
        timer = FirstTokenTimer()
        usage_raw: dict[str, Any] = {}
        saw_usage = False
        saw_terminal = False

        def current_usage() -> Usage:
            if not saw_usage:
                return Usage.unknown()
            return usage_from_anthropic(usage_raw, known=True)

        def merge_usage(raw_usage: object) -> None:
            nonlocal saw_usage
            if not isinstance(raw_usage, dict) or not raw_usage:
                return
            saw_usage = True
            for key in (
                "input_tokens",
                "output_tokens",
                "cache_read_input_tokens",
                "cache_creation_input_tokens",
            ):
                if raw_usage.get(key) is not None:
                    usage_raw[key] = raw_usage[key]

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
                merge_usage(event.get("message", {}).get("usage"))
            elif event_type == "content_block_delta":
                delta = event.get("delta") or {}
                if delta.get("type") == "text_delta" and delta.get("text"):
                    timer.mark()
                    yield StreamResult(delta=delta["text"])
            elif event_type == "message_delta":
                merge_usage(event.get("usage"))
            elif event_type == "message_stop":
                saw_terminal = True
            elif event_type == "error":
                error_obj = event.get("error") or {}
                raise UpstreamError(
                    "upstream_stream_failed",
                    error_obj.get("message", "上游流式响应失败"),
                    502,
                    True,
                    usage=current_usage(),
                )
        if not saw_terminal:
            # 上游没有发送 message_stop 就 EOF（断连 / 截断），按失败处理。
            raise UpstreamError(
                "upstream_stream_incomplete",
                "上游流在成功终态 message_stop 之前结束",
                502,
                True,
                usage=current_usage(),
            )
        yield StreamResult(
            usage=current_usage(),
            first_token_latency_ms=timer.first_token_latency_ms,
        )


register_provider("anthropic_messages", AnthropicMessagesAdapter)
