"""针对评审补测项的单元测试：流式预检、终态校验、退避上限、用量口径、限流恢复。

在项目根目录执行：.venv/bin/python -m unittest discover -s tests -v
"""
import asyncio
import json
import random
import sys
import time
import unittest
from dataclasses import replace
from pathlib import Path
from unittest.mock import AsyncMock, patch

import httpx

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from api.main import app
from model.config import MODEL_CONFIGS
from model.schemas import GatewayError, LLMRequest, Usage
from service import retry as retry_module
from service.adapters import StreamResult, UpstreamError
from service.adapters import anthropic_messages as anthropic_module
from service.adapters import openai_responses as openai_module
from service.gateway_service import call_with_fallback
from service.metrics import get_metrics
from service.rate_limit import ModelRateLimiter, rate_limiter
from service.trace_service import CALL_TRACES


class FakeProvider:
    protocol = "openai_responses"

    def __init__(self, events=(), complete_result=None, complete_error=None):
        self.events = list(events)
        self.complete_result = complete_result
        self.complete_error = complete_error

    async def complete(self, config, messages, timeout_seconds, response_schema):
        if self.complete_error is not None:
            raise self.complete_error
        return self.complete_result

    async def stream(self, config, messages, timeout_seconds):
        for item in self.events:
            if isinstance(item, BaseException):
                raise item
            yield item


def fake_sse(events):
    async def generator(url, headers, payload, timeout_seconds):
        for event in events:
            yield None, json.dumps(event, ensure_ascii=False)

    return generator


async def collect(gen):
    out = []
    async for item in gen:
        out.append(item)
    return out


def parsed_frames(body: str) -> list[dict]:
    frames = []
    for line in body.splitlines():
        if line.startswith("data: "):
            frames.append(json.loads(line[6:]))
    return frames


class GatewayTestBase(unittest.TestCase):
    def setUp(self) -> None:
        CALL_TRACES.clear()
        rate_limiter._hits.clear()
        rate_limiter.window_seconds = 60.0
        rate_limiter._clock = time.monotonic

    def async_run(self, coro):
        return asyncio.run(coro)


class BackoffTests(GatewayTestBase):
    def test_backoff_delay_within_exponential_cap(self) -> None:
        rng = random.Random(42)
        for attempt in (1, 2, 3, 4):
            cap = retry_module.BASE_DELAY * (2 ** (attempt - 1))
            for _ in range(100):
                delay = retry_module.backoff_delay(attempt, rng)
                self.assertGreaterEqual(delay, cap * 0.5)
                self.assertLessEqual(delay, cap)

    def test_retry_call_keeps_real_attempts_on_failure(self) -> None:
        calls = {"count": 0}

        async def failing():
            calls["count"] += 1
            raise UpstreamError("upstream_timeout", "超时", 504, True)

        with patch.object(retry_module, "backoff", AsyncMock()) as mocked_backoff:
            with self.assertRaises(UpstreamError) as ctx:
                self.async_run(retry_module.retry_call(failing))
        self.assertEqual(calls["count"], retry_module.MAX_ATTEMPTS)
        self.assertEqual(ctx.exception.attempts, retry_module.MAX_ATTEMPTS)
        self.assertEqual(mocked_backoff.await_count, retry_module.MAX_ATTEMPTS - 1)

    def test_failed_call_trace_records_attempts_and_unknown_usage(self) -> None:
        provider = FakeProvider(complete_error=UpstreamError("upstream_timeout", "超时", 504, True))
        request = LLMRequest(model="deepseek-v4-pro", messages=[{"role": "user", "content": "hi"}])
        with (
            patch("service.gateway_service.get_provider", return_value=provider),
            patch.object(rate_limiter, "acquire", AsyncMock()),
            patch.object(retry_module, "backoff", AsyncMock()),
        ):
            with self.assertRaises(GatewayError):
                self.async_run(call_with_fallback(request))

        trace = CALL_TRACES[-1]
        self.assertEqual(trace.status, "failed")
        self.assertEqual(trace.error_code, "upstream_timeout")
        self.assertEqual(trace.attempts, retry_module.MAX_ATTEMPTS)
        self.assertFalse(trace.usage_known)
        self.assertEqual(trace.input_tokens, 0)
        self.assertEqual(get_metrics()["totals"]["unknown_usage_calls"], 1)


class StructuredUsageTests(GatewayTestBase):
    def test_structured_failure_keeps_received_usage_in_trace_and_metrics(self) -> None:
        usage = Usage(input_tokens=11, output_tokens=7, cached_tokens=3, reasoning_tokens=2)
        provider = FakeProvider(complete_result=("这不是 JSON", usage))
        request = LLMRequest(
            model="deepseek-v4-pro",
            messages=[{"role": "user", "content": "hi"}],
            response_schema={"type": "object"},
        )
        with (
            patch("service.gateway_service.get_provider", return_value=provider),
            patch.object(rate_limiter, "acquire", AsyncMock()),
        ):
            with self.assertRaises(GatewayError) as ctx:
                self.async_run(call_with_fallback(request))
        self.assertEqual(ctx.exception.code, "invalid_json")

        trace = CALL_TRACES[-1]
        self.assertEqual(trace.status, "failed")
        self.assertEqual(trace.attempts, 1)
        self.assertTrue(trace.usage_known)
        self.assertEqual(trace.input_tokens, 11)
        self.assertEqual(trace.output_tokens, 7)
        self.assertEqual(trace.cached_tokens, 3)
        self.assertEqual(trace.reasoning_tokens, 2)

        totals = get_metrics()["totals"]
        self.assertEqual(totals["input_tokens"], 11)
        self.assertEqual(totals["output_tokens"], 7)
        self.assertEqual(totals["cached_tokens"], 3)
        self.assertEqual(totals["reasoning_tokens"], 2)
        self.assertEqual(totals["unknown_usage_calls"], 0)


class StreamTerminalTests(GatewayTestBase):
    def openai_stream(self, events):
        config = MODEL_CONFIGS["deepseek-v4-pro"]
        adapter = openai_module.OpenAIResponsesAdapter()
        with (
            patch.object(openai_module, "stream_sse", fake_sse(events)),
            patch.object(openai_module, "get_api_key", return_value="test-key"),
        ):
            return self.async_run(collect(adapter.stream(config, [], 5.0)))

    def anthropic_stream(self, events):
        config = MODEL_CONFIGS["deepseek-v4-flash"]
        adapter = anthropic_module.AnthropicMessagesAdapter()
        with (
            patch.object(anthropic_module, "stream_sse", fake_sse(events)),
            patch.object(anthropic_module, "get_api_key", return_value="test-key"),
        ):
            return self.async_run(collect(adapter.stream(config, [], 5.0)))

    def test_openai_completed_parses_usage_details(self) -> None:
        results = self.openai_stream(
            [
                {"type": "response.output_text.delta", "delta": "你好"},
                {
                    "type": "response.completed",
                    "response": {
                        "usage": {
                            "input_tokens": 10,
                            "output_tokens": 4,
                            "input_tokens_details": {"cached_tokens": 6},
                            "output_tokens_details": {"reasoning_tokens": 3},
                        }
                    },
                },
            ]
        )
        self.assertEqual(results[0].delta, "你好")
        usage = results[-1].usage
        self.assertEqual(usage.input_tokens, 10)
        self.assertEqual(usage.output_tokens, 4)
        self.assertEqual(usage.cached_tokens, 6)
        self.assertEqual(usage.reasoning_tokens, 3)
        self.assertTrue(usage.usage_known)

    def test_openai_eof_without_terminal_is_incomplete(self) -> None:
        with self.assertRaises(UpstreamError) as ctx:
            self.openai_stream([{"type": "response.output_text.delta", "delta": "半截"}])
        self.assertEqual(ctx.exception.code, "upstream_stream_incomplete")
        self.assertTrue(ctx.exception.retryable)
        self.assertFalse(ctx.exception.usage.usage_known)

    def test_openai_incomplete_event_is_failure(self) -> None:
        with self.assertRaises(UpstreamError) as ctx:
            self.openai_stream(
                [
                    {"type": "response.output_text.delta", "delta": "半截"},
                    {
                        "type": "response.incomplete",
                        "response": {"incomplete_details": {"reason": "max_output_tokens"}},
                    },
                ]
            )
        self.assertEqual(ctx.exception.code, "upstream_stream_incomplete")
        self.assertIn("max_output_tokens", ctx.exception.message)

    def test_openai_failed_event_raises_stream_failed(self) -> None:
        with self.assertRaises(UpstreamError) as ctx:
            self.openai_stream(
                [
                    {"type": "response.output_text.delta", "delta": "x"},
                    {"type": "response.failed", "response": {"error": {"message": "boom"}}},
                ]
            )
        self.assertEqual(ctx.exception.code, "upstream_stream_failed")

    def test_openai_completed_without_usage_marks_unknown(self) -> None:
        results = self.openai_stream(
            [
                {"type": "response.output_text.delta", "delta": "ok"},
                {"type": "response.completed", "response": {}},
            ]
        )
        usage = results[-1].usage
        self.assertFalse(usage.usage_known)
        self.assertEqual(usage.input_tokens, 0)

    def test_anthropic_message_stop_and_cache_usage(self) -> None:
        results = self.anthropic_stream(
            [
                {
                    "type": "message_start",
                    "message": {
                        "usage": {
                            "input_tokens": 20,
                            "output_tokens": 0,
                            "cache_read_input_tokens": 8,
                            "cache_creation_input_tokens": 2,
                        }
                    },
                },
                {"type": "content_block_delta", "delta": {"type": "text_delta", "text": "你好"}},
                {"type": "message_delta", "usage": {"output_tokens": 5}},
                {"type": "message_stop"},
            ]
        )
        usage = results[-1].usage
        self.assertEqual(usage.input_tokens, 20)
        self.assertEqual(usage.output_tokens, 5)
        self.assertEqual(usage.cached_tokens, 8)
        self.assertEqual(usage.cache_creation_tokens, 2)
        self.assertTrue(usage.usage_known)

    def test_anthropic_eof_without_message_stop_keeps_partial_usage(self) -> None:
        with self.assertRaises(UpstreamError) as ctx:
            self.anthropic_stream(
                [
                    {
                        "type": "message_start",
                        "message": {"usage": {"input_tokens": 20, "output_tokens": 0, "cache_read_input_tokens": 8}},
                    },
                    {"type": "content_block_delta", "delta": {"type": "text_delta", "text": "半截"}},
                ]
            )
        self.assertEqual(ctx.exception.code, "upstream_stream_incomplete")
        self.assertTrue(ctx.exception.retryable)
        self.assertTrue(ctx.exception.usage.usage_known)
        self.assertEqual(ctx.exception.usage.input_tokens, 20)
        self.assertEqual(ctx.exception.usage.cached_tokens, 8)

    def test_anthropic_error_event_keeps_partial_usage(self) -> None:
        with self.assertRaises(UpstreamError) as ctx:
            self.anthropic_stream(
                [
                    {"type": "message_start", "message": {"usage": {"input_tokens": 9, "output_tokens": 0}}},
                    {"type": "error", "error": {"message": "overloaded"}},
                ]
            )
        self.assertEqual(ctx.exception.code, "upstream_stream_failed")
        self.assertEqual(ctx.exception.usage.input_tokens, 9)


class StreamPreflightHTTPTests(GatewayTestBase):
    def run_client(self, coro_factory):
        async def runner():
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                return await coro_factory(client)

        return self.async_run(runner())

    def test_unknown_model_stream_returns_http_json(self) -> None:
        async def scenario(client):
            r = await client.post(
                "/v1/llm/stream",
                json={"model": "gpt-4o", "messages": [{"role": "user", "content": "hi"}]},
            )
            return r

        r = self.run_client(scenario)
        self.assertEqual(r.status_code, 400)
        self.assertTrue(r.headers["content-type"].startswith("application/json"))
        self.assertEqual(r.json()["detail"]["code"], "unknown_model")

    def test_missing_prompt_variable_stream_returns_http_json(self) -> None:
        async def scenario(client):
            r = await client.post(
                "/v1/llm/stream",
                json={
                    "model": "deepseek-v4-pro",
                    "messages": [{"role": "user", "content": "hi"}],
                    "prompt": {"name": "knowledge_decision", "version": "v2", "variables": {}},
                },
            )
            return r

        r = self.run_client(scenario)
        self.assertEqual(r.status_code, 400)
        self.assertTrue(r.headers["content-type"].startswith("application/json"))
        self.assertEqual(r.json()["detail"]["code"], "missing_prompt_variable")

    def test_stream_rate_limit_returns_429_json_not_200_sse(self) -> None:
        original = MODEL_CONFIGS["deepseek-v4-pro"]
        provider = FakeProvider(
            events=[
                StreamResult(delta="ok"),
                StreamResult(usage=Usage(input_tokens=1, output_tokens=1)),
            ]
        )
        MODEL_CONFIGS["deepseek-v4-pro"] = replace(original, rpm=1)
        try:
            async def scenario(client):
                with patch("service.gateway_service.get_provider", return_value=provider):
                    first = await client.post(
                        "/v1/llm/stream",
                        json={"model": "deepseek-v4-pro", "messages": [{"role": "user", "content": "hi"}]},
                    )
                    second = await client.post(
                        "/v1/llm/stream",
                        json={"model": "deepseek-v4-pro", "messages": [{"role": "user", "content": "hi"}]},
                    )
                return first, second

            first, second = self.run_client(scenario)
        finally:
            MODEL_CONFIGS["deepseek-v4-pro"] = original
        self.assertEqual(first.status_code, 200)
        self.assertTrue(first.headers["content-type"].startswith("text/event-stream"))
        self.assertEqual(second.status_code, 429)
        self.assertTrue(second.headers["content-type"].startswith("application/json"))
        self.assertTrue(second.headers.get("retry-after"))
        self.assertEqual(second.json()["detail"]["code"], "rate_limited")

    def test_unified_entry_dispatches_stream_true_to_sse(self) -> None:
        provider = FakeProvider(
            events=[
                StreamResult(delta="你好"),
                StreamResult(usage=Usage(input_tokens=3, output_tokens=2)),
            ]
        )

        async def scenario(client):
            with patch("service.gateway_service.get_provider", return_value=provider):
                return await client.post(
                    "/v1/llm",
                    json={
                        "model": "deepseek-v4-pro",
                        "stream": True,
                        "messages": [{"role": "user", "content": "hi"}],
                    },
                )

        r = self.run_client(scenario)
        self.assertEqual(r.status_code, 200)
        self.assertTrue(r.headers["content-type"].startswith("text/event-stream"))
        frames = parsed_frames(r.text)
        self.assertEqual(frames[0]["type"], "content.delta")
        self.assertEqual(frames[-1]["type"], "response.completed")

    def test_unified_entry_stream_and_schema_is_400(self) -> None:
        async def scenario(client):
            return await client.post(
                "/v1/llm",
                json={
                    "model": "deepseek-v4-pro",
                    "stream": True,
                    "messages": [{"role": "user", "content": "hi"}],
                    "response_schema": {"type": "object"},
                },
            )

        r = self.run_client(scenario)
        self.assertEqual(r.status_code, 400)
        self.assertEqual(r.json()["detail"]["code"], "unsupported_combination")


class RateLimitWindowTests(GatewayTestBase):
    def test_window_recovery_with_controlled_clock(self) -> None:
        now = [1000.0]
        limiter = ModelRateLimiter(window_seconds=60.0, clock=lambda: now[0])

        async def scenario():
            await limiter.acquire("pro", 2)
            await limiter.acquire("pro", 2)
            with self.assertRaises(GatewayError) as ctx:
                await limiter.acquire("pro", 2)
            self.assertEqual(ctx.exception.code, "rate_limited")
            self.assertEqual(ctx.exception.retry_after, 60)
            # 其他模型不受影响
            await limiter.acquire("flash", 2)
            # 窗口内的第 1 条过期后恢复
            now[0] += 60.0
            await limiter.acquire("pro", 2)

        self.async_run(scenario())

    def test_short_window_retry_after_and_recovery(self) -> None:
        now = [0.0]
        limiter = ModelRateLimiter(window_seconds=1.0, clock=lambda: now[0])

        async def scenario():
            await limiter.acquire("pro", 1)
            with self.assertRaises(GatewayError) as ctx:
                await limiter.acquire("pro", 1)
            self.assertEqual(ctx.exception.retry_after, 1)
            now[0] += 1.0
            await limiter.acquire("pro", 1)

        self.async_run(scenario())


if __name__ == "__main__":
    unittest.main()
