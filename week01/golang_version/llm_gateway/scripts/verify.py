#!/usr/bin/env python3
"""LLM Gateway（Go 版）验收脚本。

在项目根目录执行：

    python3 scripts/verify.py                 # 真实 DeepSeek 检查 + 假上游韧性检查
    python3 scripts/verify.py --skip-real     # 只跑假上游：限流 / 重试 / SSE 流内失败
    python3 scripts/verify.py --bin ./bin/llm_gateway   # 复用已编译的二进制

脚本只依赖 Python 3 标准库。它会为每个阶段启动独立的网关进程与临时配置，结束
时统一回收：

1. 真实阶段（需要环境变量或项目根目录 .env 中的 DEEPSEEK_API_KEY）：两模型调用、
   流式 SSE 与首 Token 延迟、结构化输出（response_schema / response_format）、
   提示词模板存储与引用、traces / metrics 可观测性、错误契约。
2. 韧性阶段（内置假 DeepSeek 上游，提供 /responses 与 /anthropic/v1/messages）：
   提示词里带特定标记时触发 503、流内失败、缺少成功终态或截断，用来验证：
   - 按模型独立限流（429 + Retry-After）、可配置窗口（rate_window）过期后恢复；
   - 指数退避重试（3 次总尝试，等待落在当次上限内），持续失败 trace 保留
     attempts=3 与 usage_known=false；
   - 流式首块前重试、首块后流内 response.failed；
   - 流式缺少成功终态（response.completed / message_stop）或 response.incomplete
     归为 upstream_stream_incomplete（首块前重试、首块后流内失败，保留已收用量）；
   - 统一入口 POST /v1/llm 支持 stream=true 走 SSE，以及流式预检错误返回
     HTTP 状态码 + JSON 错误体。
"""

from __future__ import annotations

import argparse
import http.client
import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

MODELS = ("deepseek-v4-pro", "deepseek-v4-flash")
SCHEMA = {
    "type": "object",
    "properties": {"name": {"type": "string"}, "age": {"type": "integer"}},
    "required": ["name", "age"],
    "additionalProperties": False,
}
EXPECTED_PARSED = {"name": "小明", "age": 18}
REAL_BASE_URL = os.environ.get("LLM_BASE_URL", "https://api.deepseek.com")

MARKER_FAIL_TWICE = "FAIL_TWICE_ONCE"
MARKER_FAIL_TWICE_STREAM = "FAIL_TWICE_STREAM"
MARKER_FAIL_AFTER_DELTA = "FAIL_AFTER_DELTA"
MARKER_FAIL_ALWAYS = "FAIL_ALWAYS"
# 流式缺少成功终态：首块后截断（已在流内输出了文本）与首块前截断（可重试）。
MARKER_STREAM_EOF_AFTER_DELTA = "STREAM_EOF_AFTER_DELTA"
MARKER_STREAM_EOF_BEFORE_DELTA = "STREAM_EOF_BEFORE_DELTA"
MOCK_UPSTREAM_FAILURES = 2
RETRY_BASE_DELAY_SECONDS = 0.2
RATE_WINDOW_SECONDS = 1.0

CONFIG_TEMPLATE = """server:
  http:
    addr: 127.0.0.1:{http_port}
  grpc:
    addr: 127.0.0.1:{grpc_port}
    timeout: 60s
llm:
  base_url: {base_url}
  api_key_env: DEEPSEEK_API_KEY
  prompts_file: prompts/templates.json
  max_attempts: 3
  retry_base_delay: {retry_base_delay}s
  rate_window: {rate_window}s
  default_timeout: 30s
  models:
    - name: deepseek-v4-pro
      provider_model: deepseek-v4-pro
      protocol: openai_responses
      rpm: {pro_rpm}
      input_price_per_million: 1.0
      output_price_per_million: 4.0
    - name: deepseek-v4-flash
      provider_model: deepseek-flash
      protocol: anthropic_messages
      rpm: {flash_rpm}
      input_price_per_million: 0.8
      output_price_per_million: 3.2
"""


# ---------------------------------------------------------------------------
# HTTP helpers (stdlib only; SSE needs incremental reads, so http.client)
# ---------------------------------------------------------------------------


@dataclass
class HttpResponse:
    status: int
    headers: dict[str, str]
    text: str
    json: object

    def detail_code(self) -> str | None:
        if isinstance(self.json, dict):
            detail = self.json.get("detail")
            if isinstance(detail, dict):
                code = detail.get("code")
                return code if isinstance(code, str) else None
        return None


def http_request(host: str, port: int, method: str, path: str, payload: object | None = None, timeout: float = 120) -> HttpResponse:
    conn = http.client.HTTPConnection(host, port, timeout=timeout)
    headers = {"Content-Type": "application/json"} if payload is not None else {}
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8") if payload is not None else None
    try:
        conn.request(method, path, body=body, headers=headers)
        resp = conn.getresponse()
        raw = resp.read()
        hdrs = {key.lower(): value for key, value in resp.getheaders()}
    finally:
        conn.close()
    text = raw.decode("utf-8", "replace")
    parsed: object = None
    if text:
        try:
            parsed = json.loads(text)
        except ValueError:
            parsed = None
    return HttpResponse(resp.status, hdrs, text, parsed)


@dataclass
class StreamResponse:
    status: int
    headers: dict[str, str]
    frames: list[dict] = field(default_factory=list)
    # Set when the response was not an SSE stream (JSON error body).
    error_body: str | None = None


def http_stream(host: str, port: int, path: str, payload: object, timeout: float = 120) -> StreamResponse:
    conn = http.client.HTTPConnection(host, port, timeout=timeout)
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    try:
        conn.request("POST", path, body=body, headers={"Content-Type": "application/json"})
        resp = conn.getresponse()
        headers = {key.lower(): value for key, value in resp.getheaders()}
        content_type = headers.get("content-type", "")
        if resp.status != 200 or not content_type.startswith("text/event-stream"):
            raw = resp.read().decode("utf-8", "replace")
            return StreamResponse(resp.status, headers, [], raw)
        frames: list[dict] = []
        while True:
            line = resp.readline()
            if not line:
                break
            text = line.decode("utf-8").rstrip("\r\n")
            if text.startswith("data: "):
                frames.append(json.loads(text[6:]))
        return StreamResponse(resp.status, headers, frames)
    finally:
        conn.close()


def stream_text(frames: list[dict]) -> str:
    return "".join(frame.get("delta", "") for frame in frames if frame.get("type") == "content.delta")


def find_frame(frames: list[dict], frame_type: str) -> dict | None:
    for frame in frames:
        if frame.get("type") == frame_type:
            return frame
    return None


# ---------------------------------------------------------------------------
# Fake upstream for the resilience phase
# ---------------------------------------------------------------------------


def _extract_text(path: str, payload: dict) -> str:
    if path.startswith("/responses"):
        return " ".join(str(item.get("content", "")) for item in payload.get("input", []))
    return " ".join(str(message.get("content", "")) for message in payload.get("messages", []))


def _openai_completion(text: str) -> dict:
    return {
        "output": [{"type": "message", "content": [{"type": "output_text", "text": text}]}],
        "usage": {
            "input_tokens": 8,
            "output_tokens": 4,
            "input_tokens_details": {"cached_tokens": 3},
            "output_tokens_details": {"reasoning_tokens": 1},
        },
    }


def _anthropic_completion(text: str) -> dict:
    return {
        "content": [{"type": "text", "text": text}],
        "usage": {
            "input_tokens": 8,
            "output_tokens": 4,
            "cache_read_input_tokens": 2,
            "cache_creation_input_tokens": 1,
        },
    }


def _openai_stream_events(marker: str | None) -> list[dict]:
    if marker == MARKER_FAIL_AFTER_DELTA:
        return [
            {"type": "response.output_text.delta", "delta": "前"},
            {"type": "response.failed", "response": {"error": {"message": "mock stream broken"}}},
        ]
    if marker == MARKER_STREAM_EOF_AFTER_DELTA:
        # response.incomplete 明确不是成功终态，且发生在已输出文本之后。
        return [
            {"type": "response.output_text.delta", "delta": "前"},
            {"type": "response.incomplete", "response": {"incomplete_details": {"reason": "max_output_tokens"}}},
        ]
    if marker == MARKER_STREAM_EOF_BEFORE_DELTA:
        # 只发 response.created 就 EOF：缺少 response.completed，可重试。
        return [{"type": "response.created"}]
    return [
        {"type": "response.output_text.delta", "delta": "mock-"},
        {"type": "response.output_text.delta", "delta": "ok"},
        {
            "type": "response.completed",
            "response": {
                "usage": {
                    "input_tokens": 5,
                    "output_tokens": 2,
                    "input_tokens_details": {"cached_tokens": 3},
                    "output_tokens_details": {"reasoning_tokens": 1},
                }
            },
        },
    ]


def _anthropic_stream_events(marker: str | None) -> list[dict]:
    if marker == MARKER_FAIL_AFTER_DELTA:
        return [
            {"type": "content_block_delta", "delta": {"type": "text_delta", "text": "前"}},
            {"type": "error", "error": {"message": "mock stream broken"}},
        ]
    if marker == MARKER_STREAM_EOF_AFTER_DELTA:
        # message_start 已报告 input/cache 用量，但缺少 message_stop 就 EOF。
        return [
            {
                "type": "message_start",
                "message": {"usage": {"input_tokens": 5, "output_tokens": 0, "cache_read_input_tokens": 2}},
            },
            {"type": "content_block_delta", "delta": {"type": "text_delta", "text": "前"}},
        ]
    if marker == MARKER_STREAM_EOF_BEFORE_DELTA:
        return [
            {"type": "message_start", "message": {"usage": {"input_tokens": 5, "output_tokens": 0}}},
        ]
    return [
        {
            "type": "message_start",
            "message": {
                "usage": {
                    "input_tokens": 5,
                    "output_tokens": 0,
                    "cache_read_input_tokens": 2,
                    "cache_creation_input_tokens": 1,
                }
            },
        },
        {"type": "content_block_delta", "delta": {"type": "text_delta", "text": "mock-ok"}},
        {"type": "message_delta", "usage": {"output_tokens": 2}},
        {"type": "message_stop"},
    ]


class FakeUpstreamState:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.counters: dict[str, int] = {}
        self.requests: list[dict] = []

    def count_marker(self, marker: str) -> int:
        with self.lock:
            return sum(1 for item in self.requests if marker in item["text"])

    def take_marker_hit(self, marker: str) -> int:
        with self.lock:
            hits = self.counters.get(marker, 0)
            self.counters[marker] = hits + 1
            return hits


class FakeUpstreamHandler(BaseHTTPRequestHandler):
    # HTTP/1.0: every response closes the connection, which lets the SSE
    # responses terminate by EOF without chunked framing.
    protocol_version = "HTTP/1.0"

    def log_message(self, format: str, *args: object) -> None:  # noqa: A002 - silence access logs
        return

    @property
    def state(self) -> FakeUpstreamState:
        return self.server.state  # type: ignore[attr-defined]

    def _json(self, status: int, payload: dict) -> None:
        raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _sse(self, events: list[dict]) -> None:
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        for event in events:
            self.wfile.write(f"data: {json.dumps(event, ensure_ascii=False)}\n\n".encode("utf-8"))
            self.wfile.flush()

    def do_POST(self) -> None:  # noqa: N802 - BaseHTTPRequestHandler API
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length else b""
        if self.path == "/__reset":
            with self.state.lock:
                self.state.counters.clear()
                self.state.requests.clear()
            self._json(200, {"ok": True})
            return
        try:
            payload = json.loads(raw.decode("utf-8"))
        except ValueError:
            self._json(400, {"error": {"message": "invalid json"}})
            return
        text = _extract_text(self.path, payload)
        stream = bool(payload.get("stream"))
        with self.state.lock:
            self.state.requests.append({"path": self.path, "text": text, "stream": stream})
        marker = next(
            (
                item
                for item in (
                    MARKER_FAIL_TWICE,
                    MARKER_FAIL_TWICE_STREAM,
                    MARKER_FAIL_AFTER_DELTA,
                    MARKER_FAIL_ALWAYS,
                    MARKER_STREAM_EOF_AFTER_DELTA,
                    MARKER_STREAM_EOF_BEFORE_DELTA,
                )
                if item in text
            ),
            None,
        )
        if marker == MARKER_FAIL_ALWAYS:
            self._json(503, {"error": {"message": "mock upstream unavailable"}})
            return
        if marker in (MARKER_FAIL_TWICE, MARKER_FAIL_TWICE_STREAM):
            if self.state.take_marker_hit(marker) < MOCK_UPSTREAM_FAILURES:
                self._json(503, {"error": {"message": "mock upstream unavailable"}})
                return
        if self.path.startswith("/responses"):
            if stream:
                self._sse(_openai_stream_events(marker))
            else:
                self._json(200, _openai_completion("mock-ok"))
            return
        if self.path.startswith("/anthropic/v1/messages"):
            if stream:
                self._sse(_anthropic_stream_events(marker))
            else:
                self._json(200, _anthropic_completion("mock-ok"))
            return
        self._json(404, {"error": {"message": "not found"}})


class FakeUpstream:
    def __init__(self) -> None:
        self.state = FakeUpstreamState()
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), FakeUpstreamHandler)
        self.server.state = self.state  # type: ignore[attr-defined]
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    def start(self) -> None:
        self.thread.start()

    def stop(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)


# ---------------------------------------------------------------------------
# Gateway process management
# ---------------------------------------------------------------------------


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class GatewayProcess:
    def __init__(self, binary: str, base_url: str, pro_rpm: int = 60, flash_rpm: int = 60,
                 retry_base_delay: float = 0.5, rate_window: float = 60.0,
                 api_key: str | None = None) -> None:
        self.http_port = free_port()
        self.grpc_port = free_port()
        self.dir = Path(tempfile.mkdtemp(prefix="llm_gateway_verify_"))
        config = CONFIG_TEMPLATE.format(
            http_port=self.http_port,
            grpc_port=self.grpc_port,
            base_url=base_url,
            retry_base_delay=retry_base_delay,
            rate_window=rate_window,
            pro_rpm=pro_rpm,
            flash_rpm=flash_rpm,
        )
        (self.dir / "config.yaml").write_text(config, encoding="utf-8")
        # Keep the log outside the config directory: Kratos' file source reads
        # every file in the directory passed via -conf, so a log file next to
        # config.yaml would be parsed as configuration and crash the process.
        log_fd, log_name = tempfile.mkstemp(prefix="llm_gateway_verify_", suffix=".log")
        os.close(log_fd)
        self.log_path = Path(log_name)
        self._log_file = open(self.log_path, "w", encoding="utf-8")
        env = dict(os.environ)
        if api_key is not None:
            env["DEEPSEEK_API_KEY"] = api_key
        self.proc = subprocess.Popen(
            [binary, "-conf", str(self.dir)],
            cwd=str(ROOT),
            env=env,
            stdout=self._log_file,
            stderr=subprocess.STDOUT,
        )

    def wait_ready(self, timeout: float = 20) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError("网关进程提前退出:\n" + self.log_tail())
            try:
                response = http_request("127.0.0.1", self.http_port, "GET", "/v1/prompts", timeout=2)
                if response.status == 200:
                    return
            except OSError:
                pass
            time.sleep(0.2)
        raise RuntimeError("网关未在预期时间内就绪:\n" + self.log_tail())

    def log_tail(self, lines: int = 25) -> str:
        self._log_file.flush()
        try:
            content = self.log_path.read_text(encoding="utf-8", errors="replace").splitlines()
        except OSError:
            return ""
        return "\n".join(content[-lines:])

    def stop(self) -> None:
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=5)
        self._log_file.close()
        self.log_path.unlink(missing_ok=True)
        (self.dir / "config.yaml").unlink(missing_ok=True)
        self.dir.rmdir()


# ---------------------------------------------------------------------------
# Verification checks
# ---------------------------------------------------------------------------


class GatewayClient:
    def __init__(self, port: int) -> None:
        self.port = port

    def call(self, method: str, path: str, payload: object | None = None, timeout: float = 120) -> HttpResponse:
        return http_request("127.0.0.1", self.port, method, path, payload, timeout)

    def stream(self, payload: object, timeout: float = 120) -> StreamResponse:
        return http_stream("127.0.0.1", self.port, "/v1/llm/stream", payload, timeout)

    def llm(self, model: str, content: str, **extra: object) -> HttpResponse:
        body: dict[str, object] = {"model": model, "messages": [{"role": "user", "content": content}]}
        body.update(extra)
        return self.call("POST", "/v1/llm", body)

    def traces(self) -> list[dict]:
        payload = self.call("GET", "/v1/traces").json
        return payload.get("traces", []) if isinstance(payload, dict) else []

    def metrics(self) -> dict:
        payload = self.call("GET", "/v1/metrics").json
        return payload if isinstance(payload, dict) else {}

    def prompts(self, query: str = "") -> list[dict]:
        path = "/v1/prompts" + (f"?{query}" if query else "")
        payload = self.call("GET", path).json
        return payload.get("prompts", []) if isinstance(payload, dict) else []


class Verifier:
    def __init__(self) -> None:
        self.results: list[tuple[str, bool, str]] = []

    def record(self, name: str, ok: bool, evidence: str = "") -> None:
        self.results.append((name, ok, evidence))
        status = "PASS" if ok else "FAIL"
        print(f"[{status}] {name}" + (f" | {evidence}" if evidence else ""))

    # ----- real upstream phase -------------------------------------------

    def check_real(self, client: GatewayClient) -> None:
        print("== 真实上游阶段（DeepSeek） ==")
        self.check_models(client)
        self.check_stream(client)
        self.check_structured(client)
        self.check_prompt(client)
        self.check_observability(client)
        self.check_error_contract(client)
        self.check_stream_preflight(client)

    def check_models(self, client: GatewayClient) -> None:
        for model in MODELS:
            response = client.llm(model, "只说：你好")
            data = response.json if isinstance(response.json, dict) else {}
            usage = data.get("usage") if isinstance(data.get("usage"), dict) else {}
            ok = (
                response.status == 200
                and bool(data.get("content"))
                and usage.get("input_tokens", 0) > 0
                and usage.get("output_tokens", 0) > 0
                and usage.get("usage_known") is True
                and {"cached_tokens", "reasoning_tokens", "cache_creation_tokens"} <= set(usage)
                and data.get("attempts") == 1
            )
            self.record(
                f"两模型调用 · {model}",
                ok,
                f"status={response.status} content={data.get('content')!r} usage={usage}",
            )

    def check_stream(self, client: GatewayClient) -> None:
        for model in MODELS:
            response = client.stream(
                {"model": model, "messages": [{"role": "user", "content": "只说：你好世界"}]}
            )
            text = stream_text(response.frames)
            completed = find_frame(response.frames, "response.completed")
            usage = completed.get("usage") if completed else None
            ttft = completed.get("first_token_latency_ms") if completed else None
            ok = (
                response.status == 200
                and response.headers.get("content-type", "").startswith("text/event-stream")
                and bool(text)
                and completed is not None
                and isinstance(usage, dict)
                and usage.get("input_tokens", 0) > 0
                and usage.get("output_tokens", 0) > 0
                and usage.get("usage_known") is True
                and {"cached_tokens", "reasoning_tokens", "cache_creation_tokens"} <= set(usage)
                and isinstance(ttft, int)
            )
            self.record(
                f"流式 SSE + 首 Token 延迟 · {model}",
                ok,
                f"status={response.status} text={text!r} ttft={ttft}ms usage={usage}",
            )

    def check_structured(self, client: GatewayClient) -> None:
        for model in MODELS:
            for field_name in ("response_schema", "response_format"):
                response = client.llm(model, "返回JSON：名字小明，年龄18", **{field_name: SCHEMA})
                data = response.json if isinstance(response.json, dict) else {}
                ok = response.status == 200 and data.get("parsed") == EXPECTED_PARSED
                self.record(
                    f"结构化输出 · {model} · {field_name}",
                    ok,
                    f"status={response.status} parsed={data.get('parsed')}",
                )

    def check_prompt(self, client: GatewayClient) -> None:
        templates = client.prompts()
        keys = {(item.get("name"), item.get("version")) for item in templates}
        required = {("knowledge_decision", "v1"), ("knowledge_decision", "v2"), ("support_reply", "v1")}
        ok_list = (
            len(templates) >= 3
            and required <= keys
            and all(item.get("variables") for item in templates)
            and any(
                "audience" in item.get("variables", [])
                for item in templates
                if item.get("version") == "v2"
            )
        )
        self.record("提示词模板存储 · /v1/prompts", ok_list, f"count={len(templates)} keys={sorted(keys)}")

        filtered = client.prompts("name=knowledge_decision")
        ok_filter = len(filtered) == 2 and all(item.get("name") == "knowledge_decision" for item in filtered)
        self.record("提示词模板过滤 · /v1/prompts?name=", ok_filter, f"count={len(filtered)}")

        selections = [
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
            for version, selection in selections:
                response = client.llm(model, "只说：收到", prompt=selection)
                data = response.json if isinstance(response.json, dict) else {}
                self.record(
                    f"提示词模板引用 · {model} · {version}",
                    response.status == 200,
                    f"status={response.status} content={data.get('content')!r}",
                )

        missing = client.llm(
            MODELS[0],
            "只说：收到",
            prompt={"name": "knowledge_decision", "version": "v2", "variables": {"product_name": "验收系统"}},
        )
        ok_missing = missing.status == 400 and missing.detail_code() == "missing_prompt_variable"
        self.record(
            "提示词缺变量校验",
            ok_missing,
            f"status={missing.status} code={missing.detail_code()}",
        )

    def check_observability(self, client: GatewayClient) -> None:
        traces = client.traces()
        protocols = {item.get("protocol") for item in traces if item.get("protocol")}
        ok_traces = (
            len(traces) >= 10
            and {"openai_responses", "anthropic_messages"} <= protocols
            and all(item.get("input_tokens", 0) > 0 for item in traces if item.get("status") == "success")
            and any(item.get("error_code") == "missing_prompt_variable" for item in traces)
            and any(item.get("first_token_latency_ms") is not None for item in traces)
        )
        self.record("可观测 · /v1/traces", ok_traces, f"count={len(traces)} protocols={sorted(protocols)}")

        metrics = client.metrics()
        totals = metrics.get("totals", {})
        by_model = metrics.get("by_model", {})
        by_protocol = metrics.get("by_protocol", {})
        by_prompt = metrics.get("by_prompt", {})
        ok_metrics = (
            totals.get("total_tokens", 0) > 0
            and set(MODELS) <= set(by_model)
            and {"openai_responses", "anthropic_messages"} <= set(by_protocol)
            and "knowledge_decision:v1" in by_prompt
            and "knowledge_decision:v2" in by_prompt
            and by_protocol.get("openai_responses", {}).get("avg_first_token_latency_ms") is not None
            and by_protocol.get("anthropic_messages", {}).get("avg_first_token_latency_ms") is not None
        )
        self.record("可观测 · /v1/metrics 分类统计", ok_metrics, f"totals={totals}")

    def check_error_contract(self, client: GatewayClient) -> None:
        unknown = client.llm("gpt-4o", "hi")
        combo = client.llm(MODELS[0], "hi", stream=True, response_schema=SCHEMA)
        timeout = client.llm(MODELS[0], "hi", timeout_seconds=121)
        codes = {
            "unknown": (unknown.status, unknown.detail_code()),
            "unified stream+schema": (combo.status, combo.detail_code()),
            "timeout_seconds=121": (timeout.status, timeout.detail_code()),
        }
        ok = (
            codes["unknown"] == (400, "unknown_model")
            and codes["unified stream+schema"] == (400, "unsupported_combination")
            and codes["timeout_seconds=121"] == (400, "invalid_request")
        )
        self.record("错误契约 · 非流式校验", ok, json.dumps(codes, ensure_ascii=False))

        # 统一入口 POST /v1/llm 的 stream=true 现在与 /v1/llm/stream 一样返回 SSE。
        unified_stream = http_stream(
            "127.0.0.1",
            client.port,
            "/v1/llm",
            {"model": MODELS[0], "stream": True, "messages": [{"role": "user", "content": "只说：你好"}]},
        )
        unified_completed = find_frame(unified_stream.frames, "response.completed")
        ok_unified = (
            unified_stream.status == 200
            and unified_stream.headers.get("content-type", "").startswith("text/event-stream")
            and unified_completed is not None
            and bool(stream_text(unified_stream.frames))
        )
        self.record(
            "统一入口 /v1/llm · stream=true 分派 SSE",
            ok_unified,
            f"status={unified_stream.status} frames={len(unified_stream.frames)} "
            f"content-type={unified_stream.headers.get('content-type')}",
        )

        unknown_stream = client.stream(
            {"model": "gpt-4o", "messages": [{"role": "user", "content": "hi"}]}
        )
        combo_stream = client.stream(
            {
                "model": MODELS[0],
                "messages": [{"role": "user", "content": "hi"}],
                "response_schema": SCHEMA,
            }
        )
        parsed_unknown = json.loads(unknown_stream.error_body or "{}")
        ok_stream = (
            unknown_stream.status == 400
            and not unknown_stream.frames
            and parsed_unknown.get("detail", {}).get("code") == "unknown_model"
            and unknown_stream.headers.get("content-type", "").startswith("application/json")
            and combo_stream.status == 400
            and not combo_stream.frames
            and json.loads(combo_stream.error_body or "{}").get("detail", {}).get("code") == "unsupported_combination"
        )
        self.record(
            "错误契约 · 流式预检（别名入口）",
            ok_stream,
            f"unknown={unknown_stream.status}/{parsed_unknown.get('detail', {}).get('code')} "
            f"combo={combo_stream.status}",
        )

    def check_stream_preflight(self, client: GatewayClient) -> None:
        # 模板/凭据等预检失败必须返回 HTTP 状态码 + JSON，而不是先回 200 SSE。
        missing_prompt = {
            "model": MODELS[0],
            "messages": [{"role": "user", "content": "hi"}],
            "prompt": {"name": "knowledge_decision", "version": "v2", "variables": {}},
        }
        alias = client.stream(missing_prompt)
        alias_error = json.loads(alias.error_body or "{}")
        ok_alias = (
            alias.status == 400
            and not alias.frames
            and alias.headers.get("content-type", "").startswith("application/json")
            and alias_error.get("detail", {}).get("code") == "missing_prompt_variable"
        )
        self.record(
            "流式预检 · 缺模板变量返回 400 JSON",
            ok_alias,
            f"status={alias.status} code={alias_error.get('detail', {}).get('code')}",
        )

        unified = http_stream(
            "127.0.0.1",
            client.port,
            "/v1/llm",
            {**missing_prompt, "stream": True},
        )
        unified_error = json.loads(unified.error_body or "{}")
        ok_unified = (
            unified.status == 400
            and not unified.frames
            and unified.headers.get("content-type", "").startswith("application/json")
            and unified_error.get("detail", {}).get("code") == "missing_prompt_variable"
        )
        self.record(
            "流式预检 · 统一入口 stream=true 返回 400 JSON",
            ok_unified,
            f"status={unified.status} code={unified_error.get('detail', {}).get('code')}",
        )

    # ----- resilience phase (fake upstream) ------------------------------

    def check_resilience(self, binary: str) -> None:
        print("== 韧性阶段（假上游） ==")
        upstream = FakeUpstream()
        upstream.start()
        try:
            base_url = f"http://127.0.0.1:{upstream.port}"

            # Instance A: pro RPM=2 and a 1s sliding window to observe the
            # per-model rate limit, Retry-After, and recovery after the window.
            gateway = GatewayProcess(
                binary,
                base_url,
                pro_rpm=2,
                flash_rpm=60,
                rate_window=RATE_WINDOW_SECONDS,
                api_key="fake-key",
            )
            try:
                gateway.wait_ready()
                client = GatewayClient(gateway.http_port)
                self.check_rate_limit(client)
                self.check_stream_rate_limit(client)
            finally:
                gateway.stop()

            # Instance B: generous RPM, short retry base for deterministic timing.
            gateway = GatewayProcess(
                binary,
                base_url,
                pro_rpm=60,
                flash_rpm=60,
                retry_base_delay=RETRY_BASE_DELAY_SECONDS,
                api_key="fake-key",
            )
            try:
                gateway.wait_ready()
                client = GatewayClient(gateway.http_port)
                self.check_retry(client, upstream.state)
                self.check_stream_retry_before_delta(client)
                self.check_stream_failure_after_delta(client)
                self.check_stream_requires_success_terminal(client)
                self.check_stream_unknown_model(client)
            finally:
                gateway.stop()
        finally:
            upstream.stop()

    def check_rate_limit(self, client: GatewayClient) -> None:
        before_limited = client.metrics().get("by_error_code", {}).get("rate_limited", 0)
        statuses = []
        for _ in range(3):
            response = client.llm(MODELS[0], "hi")
            statuses.append(
                (
                    response.status,
                    response.headers.get("retry-after"),
                    response.detail_code(),
                )
            )
        flash = client.llm(MODELS[1], "hi")
        # 窗口（配置 rate_window=1s）过期后同一模型恢复，证明限流不是永久封禁。
        time.sleep(RATE_WINDOW_SECONDS + 0.05)
        recovered = client.llm(MODELS[0], "hi")
        metrics = client.metrics()
        retry_after = statuses[2][1]
        ok = (
            [item[0] for item in statuses] == [200, 200, 429]
            and retry_after == "1"
            and statuses[2][2] == "rate_limited"
            and flash.status == 200
            and recovered.status == 200
            and metrics.get("by_error_code", {}).get("rate_limited") == before_limited + 1
        )
        self.record(
            f"按模型独立限流 429 + Retry-After + 窗口({RATE_WINDOW_SECONDS:g}s)恢复",
            ok,
            f"pro={statuses} flash={flash.status} recovered={recovered.status} "
            f"by_error_code={metrics.get('by_error_code')}",
        )

    def check_stream_rate_limit(self, client: GatewayClient) -> None:
        # 独立填满当前窗口（rpm=2），不依赖上一个检查留下的计数。
        time.sleep(RATE_WINDOW_SECONDS + 0.05)
        filled = [client.llm(MODELS[0], "hi").status for _ in range(2)]
        response = client.stream(
            {"model": MODELS[0], "messages": [{"role": "user", "content": "hi"}]}
        )
        error = json.loads(response.error_body or "{}")
        retry_after = response.headers.get("retry-after")
        ok = (
            filled == [200, 200]
            and response.status == 429
            and not response.frames
            and retry_after is not None
            and retry_after.isdigit()
            and error.get("detail", {}).get("code") == "rate_limited"
            and response.headers.get("content-type", "").startswith("application/json")
        )
        self.record(
            "流式预检 · 限流返回 429 JSON",
            ok,
            f"filled={filled} status={response.status} code={error.get('detail', {}).get('code')} "
            f"retry_after={retry_after}",
        )

    def check_retry(self, client: GatewayClient, upstream: FakeUpstreamState) -> None:
        started = time.monotonic()
        response = client.llm(MODELS[0], f"hi {MARKER_FAIL_TWICE}")
        elapsed = time.monotonic() - started
        data = response.json if isinstance(response.json, dict) else {}
        upstream_calls = upstream.count_marker(MARKER_FAIL_TWICE)
        # 两次退避上限分别为 base*1 与 base*2，抖动限制在 [cap/2, cap]：
        # 最短 base*0.5*(1+2)，最长 base*(1+2)。
        ok = (
            response.status == 200
            and data.get("attempts") == 3
            and elapsed >= RETRY_BASE_DELAY_SECONDS * 0.5 * 3 * 0.9
            and elapsed <= RETRY_BASE_DELAY_SECONDS * 3 + 0.5
            and upstream_calls == 3
        )
        self.record(
            "指数退避重试 ≤3 次且等待不超上限",
            ok,
            f"status={response.status} attempts={data.get('attempts')} "
            f"upstream_calls={upstream_calls} elapsed={elapsed:.2f}s",
        )

        # 持续失败：失败 trace 保留真实 attempts=3 与 usage_known=false。
        failed = client.llm(MODELS[0], f"hi {MARKER_FAIL_ALWAYS}")
        last_trace = (client.traces() or [{}])[-1]
        ok_failed = (
            failed.status == 502
            and failed.detail_code() == "upstream_server_error"
            and last_trace.get("status") == "failed"
            and last_trace.get("error_code") == "upstream_server_error"
            and last_trace.get("attempts") == 3
            and last_trace.get("usage_known") is False
        )
        self.record(
            "持续失败 trace 保留 attempts=3 与 usage_known=false",
            ok_failed,
            f"status={failed.status} attempts={last_trace.get('attempts')} "
            f"usage_known={last_trace.get('usage_known')}",
        )

    def check_stream_retry_before_delta(self, client: GatewayClient) -> None:
        response = client.stream(
            {
                "model": MODELS[0],
                "messages": [{"role": "user", "content": f"hi {MARKER_FAIL_TWICE_STREAM}"}],
            }
        )
        completed = find_frame(response.frames, "response.completed")
        text = stream_text(response.frames)
        last_trace = (client.traces() or [{}])[-1]
        ok = (
            response.status == 200
            and completed is not None
            and text == "mock-ok"
            and last_trace.get("attempts") == 3
            and last_trace.get("status") == "success"
            and last_trace.get("first_token_latency_ms") is not None
        )
        self.record(
            "流式首块前重试（总尝试 ≤3）",
            ok,
            f"status={response.status} text={text!r} trace_attempts={last_trace.get('attempts')} "
            f"ttft={last_trace.get('first_token_latency_ms')}",
        )

    def check_stream_failure_after_delta(self, client: GatewayClient) -> None:
        response = client.stream(
            {
                "model": MODELS[0],
                "messages": [{"role": "user", "content": f"hi {MARKER_FAIL_AFTER_DELTA}"}],
            }
        )
        first = response.frames[0] if response.frames else {}
        last = response.frames[-1] if response.frames else {}
        last_trace = (client.traces() or [{}])[-1]
        ok = (
            response.status == 200
            and len(response.frames) == 2
            and first.get("type") == "content.delta"
            and first.get("delta") == "前"
            and last.get("type") == "response.failed"
            and last.get("code") == "upstream_stream_failed"
            and bool(last.get("error"))
            and find_frame(response.frames, "response.completed") is None
            and last_trace.get("attempts") == 1
            and last_trace.get("status") == "failed"
        )
        self.record(
            "流式首块后失败走 response.failed",
            ok,
            f"frames={response.frames} trace_attempts={last_trace.get('attempts')}",
        )

    def check_stream_requires_success_terminal(self, client: GatewayClient) -> None:
        # 1) 首块后缺少成功终态：不再静默成功，走 response.failed
        #    upstream_stream_incomplete；OpenAI 协议未收到 usage → usage_known=false。
        pro = client.stream(
            {"model": MODELS[0], "messages": [{"role": "user", "content": f"hi {MARKER_STREAM_EOF_AFTER_DELTA}"}]}
        )
        pro_last = pro.frames[-1] if pro.frames else {}
        pro_trace = (client.traces() or [{}])[-1]
        ok_pro = (
            pro.status == 200
            and len(pro.frames) >= 2
            and pro.frames[0].get("type") == "content.delta"
            and pro_last.get("type") == "response.failed"
            and pro_last.get("code") == "upstream_stream_incomplete"
            and find_frame(pro.frames, "response.completed") is None
            and pro_trace.get("status") == "failed"
            and pro_trace.get("error_code") == "upstream_stream_incomplete"
            and pro_trace.get("attempts") == 1
            and pro_trace.get("usage_known") is False
        )
        self.record(
            "流式缺成功终态（response.incomplete）→ 流内失败且 usage_known=false",
            ok_pro,
            f"status={pro.status} last={pro_last.get('code')} trace={pro_trace.get('attempts')}/"
            f"{pro_trace.get('usage_known')}",
        )

        # 2) Anthropic 协议：message_start 已报告用量但缺少 message_stop 就 EOF，
        #    失败 trace 保留已收 input/cache 用量且 usage_known=true。
        flash = client.stream(
            {"model": MODELS[1], "messages": [{"role": "user", "content": f"hi {MARKER_STREAM_EOF_AFTER_DELTA}"}]}
        )
        flash_last = flash.frames[-1] if flash.frames else {}
        flash_trace = (client.traces() or [{}])[-1]
        ok_flash = (
            flash.status == 200
            and len(flash.frames) >= 2
            and flash.frames[0].get("type") == "content.delta"
            and flash_last.get("type") == "response.failed"
            and flash_last.get("code") == "upstream_stream_incomplete"
            and find_frame(flash.frames, "response.completed") is None
            and flash_trace.get("status") == "failed"
            and flash_trace.get("error_code") == "upstream_stream_incomplete"
            and flash_trace.get("attempts") == 1
            and flash_trace.get("usage_known") is True
            and flash_trace.get("input_tokens") == 5
            and flash_trace.get("cached_tokens") == 2
        )
        self.record(
            "流式缺 message_stop → 流内失败且保留已收用量",
            ok_flash,
            f"status={flash.status} last={flash_last.get('code')} input={flash_trace.get('input_tokens')} "
            f"cached={flash_trace.get('cached_tokens')} usage_known={flash_trace.get('usage_known')}",
        )

        # 3) 首块前 EOF 缺终态：可重试（3 次尝试）后以 HTTP 502 JSON 返回
        #    upstream_stream_incomplete，trace 记录真实 attempts。
        before = client.stream(
            {"model": MODELS[0], "messages": [{"role": "user", "content": f"hi {MARKER_STREAM_EOF_BEFORE_DELTA}"}]}
        )
        before_error = json.loads(before.error_body or "{}")
        before_trace = (client.traces() or [{}])[-1]
        ok_before = (
            before.status == 502
            and not before.frames
            and before.headers.get("content-type", "").startswith("application/json")
            and before_error.get("detail", {}).get("code") == "upstream_stream_incomplete"
            and before_trace.get("status") == "failed"
            and before_trace.get("error_code") == "upstream_stream_incomplete"
            and before_trace.get("attempts") == 3
        )
        self.record(
            "流式首块前缺终态 → 重试 3 次后 502 JSON",
            ok_before,
            f"status={before.status} code={before_error.get('detail', {}).get('code')} "
            f"attempts={before_trace.get('attempts')}",
        )

    def check_stream_unknown_model(self, client: GatewayClient) -> None:
        response = client.stream(
            {"model": "gpt-4o", "messages": [{"role": "user", "content": "hi"}]}
        )
        error = json.loads(response.error_body or "{}")
        ok = (
            response.status == 400
            and not response.frames
            and error.get("detail", {}).get("code") == "unknown_model"
            and response.headers.get("content-type", "").startswith("application/json")
        )
        self.record(
            "流式预检 · 未知模型返回 400 JSON",
            ok,
            f"status={response.status} code={error.get('detail', {}).get('code')}",
        )


# ---------------------------------------------------------------------------
# Entrypoint
# ---------------------------------------------------------------------------


def load_dotenv_key(name: str = "DEEPSEEK_API_KEY") -> str | None:
    if os.environ.get(name):
        return os.environ[name]
    env_file = ROOT / ".env"
    if not env_file.exists():
        return None
    for line in env_file.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        if key.strip() == name:
            return value.strip().strip("'\"") or None
    return None


def build_gateway(out_dir: Path) -> str:
    target = out_dir / "llm_gateway"
    print(f"编译网关二进制 -> {target}")
    subprocess.run(
        ["go", "build", "-o", str(target), "./cmd/llm_gateway"],
        cwd=str(ROOT),
        check=True,
    )
    return str(target)


def main() -> int:
    parser = argparse.ArgumentParser(description="LLM Gateway（Go 版）验收脚本")
    parser.add_argument("--bin", help="复用已编译的网关二进制，跳过 go build")
    parser.add_argument("--skip-real", action="store_true", help="跳过真实 DeepSeek 阶段")
    parser.add_argument("--skip-resilience", action="store_true", help="跳过假上游韧性阶段")
    args = parser.parse_args()

    verifier = Verifier()
    temp_dir = Path(tempfile.mkdtemp(prefix="llm_gateway_verify_build_"))
    try:
        binary = args.bin or build_gateway(temp_dir)

        if not args.skip_real:
            api_key = load_dotenv_key()
            if not api_key:
                print("[SKIP] 真实上游阶段已跳过：未找到 DEEPSEEK_API_KEY（环境变量或 .env）")
            else:
                gateway = GatewayProcess(binary, REAL_BASE_URL, api_key=api_key)
                try:
                    try:
                        gateway.wait_ready()
                    except RuntimeError as exc:
                        verifier.record("网关启动", False, str(exc))
                        return 1
                    verifier.check_real(GatewayClient(gateway.http_port))
                finally:
                    gateway.stop()

        if not args.skip_resilience:
            verifier.check_resilience(binary)
    finally:
        if temp_dir.exists():
            for child in temp_dir.iterdir():
                child.unlink(missing_ok=True)
            temp_dir.rmdir()

    failed = [name for name, ok, _ in verifier.results if not ok]
    total = len(verifier.results)
    print(f"\n结果：{total - len(failed)}/{total} 通过")
    if failed:
        print("失败项：" + ", ".join(failed))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
