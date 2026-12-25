"""六大功能验收脚本：在项目根目录执行 `.venv/bin/python scripts/verify.py`。"""
import asyncio
import json
import sys
import time
from dataclasses import replace
from pathlib import Path
import httpx

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from api.main import app
from model.config import MODEL_CONFIGS
from model.schemas import Usage
from service.adapters import OpenAIResponsesAdapter, UpstreamError
from service.rate_limit import rate_limiter
from service.retry import BASE_DELAY

MODELS = ("deepseek-v4-pro", "deepseek-v4-flash")
SCHEMA = {
    "type": "object",
    "properties": {"name": {"type": "string"}, "age": {"type": "integer"}},
    "required": ["name", "age"],
    "additionalProperties": False,
}
EXPECTED_PARSED = {"name": "小明", "age": 18}


class Verifier:
    def __init__(self, client: httpx.AsyncClient) -> None:
        self.client = client
        self.results: list[tuple[str, bool, str]] = []

    def record(self, name: str, ok: bool, evidence: str = "") -> None:
        self.results.append((name, ok, evidence))
        status = "PASS" if ok else "FAIL"
        print(f"[{status}] {name}" + (f" | {evidence}" if evidence else ""))

    async def run(self) -> None:
        await self.check_models()
        await self.check_stream()
        await self.check_structured()
        await self.check_prompt()
        await self.check_observability()
        await self.check_rate_limit()
        await self.check_retry()

    async def check_models(self) -> None:
        for model in MODELS:
            r = await self.client.post(
                "/v1/llm",
                json={"model": model, "messages": [{"role": "user", "content": "只说：你好"}]},
            )
            d = r.json()
            ok = r.status_code == 200 and bool(d.get("content")) and d["usage"]["input_tokens"] > 0 and d["usage"]["output_tokens"] > 0
            self.record(f"两模型调用 · {model}", ok, f"status={r.status_code} content={d.get('content')!r} usage={d.get('usage')}")

    async def check_stream(self) -> None:
        for model in MODELS:
            async with self.client.stream(
                "POST",
                "/v1/llm/stream",
                json={"model": model, "messages": [{"role": "user", "content": "只说：你好世界"}]},
            ) as r:
                text = ""
                completed = None
                async for line in r.aiter_lines():
                    if line.startswith("data: "):
                        event = json.loads(line[6:])
                        if event["type"] == "content.delta":
                            text += event["delta"]
                        elif event["type"] == "response.completed":
                            completed = event
                ttft = completed.get("first_token_latency_ms") if completed else None
                usage = completed.get("usage") if completed else None
                ok = (
                    r.status_code == 200
                    and bool(text)
                    and completed is not None
                    and usage is not None
                    and usage["input_tokens"] > 0
                    and ttft is not None
                )
                self.record(f"流式 SSE + 首 Token 延迟 · {model}", ok, f"text={text!r} ttft={ttft}ms usage={usage}")

    async def check_structured(self) -> None:
        for model in MODELS:
            for field in ("response_schema", "response_format"):
                r = await self.client.post(
                    "/v1/llm",
                    json={
                        "model": model,
                        "messages": [{"role": "user", "content": "返回JSON：名字小明，年龄18"}],
                        field: SCHEMA,
                    },
                )
                d = r.json()
                ok = r.status_code == 200 and d.get("parsed") == EXPECTED_PARSED
                self.record(f"结构化输出 · {model} · {field}", ok, f"status={r.status_code} parsed={d.get('parsed')}")

    async def check_prompt(self) -> None:
        templates = (await self.client.get("/v1/prompts")).json()
        keys = {(t["name"], t["version"]) for t in templates}
        ok_list = (
            len(templates) >= 3
            and {("knowledge_decision", "v1"), ("knowledge_decision", "v2"), ("support_reply", "v1")} <= keys
            and all(t["variables"] for t in templates)
            and any("audience" in t["variables"] for t in templates if t["version"] == "v2")
        )
        self.record("提示词模板存储 · /v1/prompts", ok_list, f"count={len(templates)} keys={sorted(keys)}")

        filtered = (await self.client.get("/v1/prompts", params={"name": "knowledge_decision"})).json()
        ok_filter = len(filtered) == 2 and all(t["name"] == "knowledge_decision" for t in filtered)
        self.record("提示词模板过滤 · /v1/prompts?name=", ok_filter, f"count={len(filtered)}")

        prompts = [
            ("v1", {"name": "knowledge_decision", "version": "v1", "variables": {"product_name": "验收系统"}}),
            (
                "v2",
                {
                    "name": "knowledge_decision",
                    "version": "v2",
                    "variables": {"product_name": "验收系统", "audience": "内部运营", "tone": "简洁"},
                },
            ),
        ]
        for model in MODELS:
            for version, selection in prompts:
                r = await self.client.post(
                    "/v1/llm",
                    json={
                        "model": model,
                        "messages": [{"role": "user", "content": "只说：收到"}],
                        "prompt": selection,
                    },
                )
                self.record(
                    f"提示词模板引用 · {model} · {version}",
                    r.status_code == 200,
                    f"status={r.status_code} content={r.json().get('content')!r}",
                )

        r = await self.client.post(
            "/v1/llm",
            json={
                "model": MODELS[0],
                "messages": [{"role": "user", "content": "只说：收到"}],
                "prompt": {"name": "knowledge_decision", "version": "v2", "variables": {"product_name": "验收系统"}},
            },
        )
        ok_missing = r.status_code == 400 and r.json().get("detail", {}).get("code") == "missing_prompt_variable"
        self.record("提示词缺变量校验", ok_missing, f"status={r.status_code} code={r.json().get('detail', {}).get('code')}")

    async def check_observability(self) -> None:
        traces = (await self.client.get("/v1/traces")).json()
        metrics = (await self.client.get("/v1/metrics")).json()
        protocols = {t["protocol"] for t in traces}
        ok_traces = (
            len(traces) >= 10
            and protocols == {"openai_responses", "anthropic_messages"}
            and all(t["input_tokens"] > 0 for t in traces if t["status"] == "success")
            and any(t["error_code"] == "missing_prompt_variable" for t in traces)
            and any(t["first_token_latency_ms"] is not None for t in traces)
        )
        self.record("可观测 · /v1/traces", ok_traces, f"count={len(traces)} protocols={sorted(protocols)}")

        ok_metrics = (
            metrics["totals"]["total_tokens"] > 0
            and set(metrics["by_model"]) == set(MODELS)
            and set(metrics["by_protocol"]) == {"openai_responses", "anthropic_messages"}
            and "knowledge_decision:v1" in metrics["by_prompt"]
            and "knowledge_decision:v2" in metrics["by_prompt"]
            and metrics["by_protocol"]["openai_responses"]["avg_first_token_latency_ms"] is not None
            and metrics["by_protocol"]["anthropic_messages"]["avg_first_token_latency_ms"] is not None
        )
        self.record("可观测 · /v1/metrics 分类统计", ok_metrics, f"totals={metrics['totals']}")

    async def check_rate_limit(self) -> None:
        original_config = MODEL_CONFIGS["deepseek-v4-pro"]
        original_complete = OpenAIResponsesAdapter.complete

        async def fake_complete(self, config, messages, timeout_seconds, response_schema):
            return ("ok", Usage(input_tokens=8, output_tokens=4))

        MODEL_CONFIGS["deepseek-v4-pro"] = replace(original_config, rpm=2)
        rate_limiter._hits.pop("deepseek-v4-pro", None)
        OpenAIResponsesAdapter.complete = fake_complete
        try:
            statuses = []
            for _ in range(3):
                r = await self.client.post(
                    "/v1/llm",
                    json={"model": "deepseek-v4-pro", "messages": [{"role": "user", "content": "hi"}]},
                )
                statuses.append((r.status_code, r.headers.get("Retry-After"), r.json().get("detail", {}).get("code")))
            r_flash = await self.client.post(
                "/v1/llm",
                json={"model": "deepseek-v4-flash", "messages": [{"role": "user", "content": "hi"}]},
            )
            metrics = (await self.client.get("/v1/metrics")).json()
        finally:
            MODEL_CONFIGS["deepseek-v4-pro"] = original_config
            rate_limiter._hits.pop("deepseek-v4-pro", None)
            OpenAIResponsesAdapter.complete = original_complete

        ok = (
            [s[0] for s in statuses] == [200, 200, 429]
            and statuses[2][1]
            and statuses[2][2] == "rate_limited"
            and r_flash.status_code == 200
            and metrics["by_error_code"].get("rate_limited") == 1
        )
        self.record("按模型独立限流 429 + Retry-After", ok, f"pro={statuses} flash={r_flash.status_code}")

    async def check_retry(self) -> None:
        original_complete = OpenAIResponsesAdapter.complete
        state = {"fails": 0}

        async def flaky_complete(self, config, messages, timeout_seconds, response_schema):
            if state["fails"] < 2:
                state["fails"] += 1
                raise UpstreamError("upstream_timeout", "模拟超时", 504, True)
            return ("ok", Usage(input_tokens=10, output_tokens=3))

        OpenAIResponsesAdapter.complete = flaky_complete
        try:
            started = time.perf_counter()
            r = await self.client.post(
                "/v1/llm",
                json={"model": "deepseek-v4-pro", "messages": [{"role": "user", "content": "hi"}]},
            )
            elapsed = time.perf_counter() - started
        finally:
            OpenAIResponsesAdapter.complete = original_complete

        d = r.json()
        ok = r.status_code == 200 and d.get("attempts") == 3 and elapsed >= BASE_DELAY * 1.5
        self.record("指数退避重试 ≤3 次", ok, f"status={r.status_code} attempts={d.get('attempts')} elapsed={elapsed:.2f}s")


async def main() -> int:
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://verify", timeout=120
    ) as client:
        verifier = Verifier(client)
        await verifier.run()
    failed = [name for name, ok, _ in verifier.results if not ok]
    print(f"\n结果：{len(verifier.results) - len(failed)}/{len(verifier.results)} 通过")
    if failed:
        print("失败项：" + ", ".join(failed))
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
