from collections import defaultdict
from typing import Any
from service.trace_service import CALL_TRACES


def _bucket() -> dict[str, Any]:
    return {
        "calls": 0,
        "success": 0,
        "failed": 0,
        "input_tokens": 0,
        "output_tokens": 0,
        "cached_tokens": 0,
        "reasoning_tokens": 0,
        "cache_creation_tokens": 0,
        "total_tokens": 0,
        "unknown_usage_calls": 0,
        "cost_usd": 0.0,
        "latency_ms_sum": 0,
        "ttft_ms_sum": 0,
        "ttft_samples": 0,
        "errors": defaultdict(int),
    }


def _finalize(bucket: dict[str, Any]) -> dict[str, Any]:
    calls = bucket["calls"]
    errors = dict(bucket["errors"])
    return {
        "calls": calls,
        "success": bucket["success"],
        "failed": bucket["failed"],
        "input_tokens": bucket["input_tokens"],
        "output_tokens": bucket["output_tokens"],
        "cached_tokens": bucket["cached_tokens"],
        "reasoning_tokens": bucket["reasoning_tokens"],
        "cache_creation_tokens": bucket["cache_creation_tokens"],
        "total_tokens": bucket["total_tokens"],
        "unknown_usage_calls": bucket["unknown_usage_calls"],
        "cost_usd": round(bucket["cost_usd"], 6),
        "avg_latency_ms": round(bucket["latency_ms_sum"] / calls, 1) if calls else None,
        "avg_first_token_latency_ms": (
            round(bucket["ttft_ms_sum"] / bucket["ttft_samples"], 1)
            if bucket["ttft_samples"]
            else None
        ),
        "errors": errors,
    }


def get_metrics() -> dict[str, Any]:
    # 按模型、协议、提示词模板、错误码分类统计 Token 消耗、延迟与首 Token 延迟。
    by_model: dict[str, Any] = defaultdict(_bucket)
    by_protocol: dict[str, Any] = defaultdict(_bucket)
    by_prompt: dict[str, Any] = defaultdict(_bucket)
    by_error_code: dict[str, int] = defaultdict(int)
    totals = _bucket()

    for trace in CALL_TRACES:
        keys = {
            "model": trace.actual_model or trace.requested_model,
            "protocol": trace.protocol or "unknown",
            "prompt": (
                f"{trace.prompt_name}:{trace.prompt_version}"
                if trace.prompt_name and trace.prompt_version
                else "none"
            ),
        }
        buckets = [totals, by_model[keys["model"]], by_protocol[keys["protocol"]], by_prompt[keys["prompt"]]]
        for bucket in buckets:
            bucket["calls"] += 1
            if trace.status == "success":
                bucket["success"] += 1
            else:
                bucket["failed"] += 1
                if trace.error_code:
                    bucket["errors"][trace.error_code] += 1
            bucket["input_tokens"] += trace.input_tokens
            bucket["output_tokens"] += trace.output_tokens
            bucket["cached_tokens"] += trace.cached_tokens
            bucket["reasoning_tokens"] += trace.reasoning_tokens
            bucket["cache_creation_tokens"] += trace.cache_creation_tokens
            bucket["total_tokens"] += trace.input_tokens + trace.output_tokens
            if not trace.usage_known:
                bucket["unknown_usage_calls"] += 1
            bucket["cost_usd"] += trace.cost_usd
            bucket["latency_ms_sum"] += trace.latency_ms
            if trace.first_token_latency_ms is not None:
                bucket["ttft_ms_sum"] += trace.first_token_latency_ms
                bucket["ttft_samples"] += 1
        if trace.status == "failed" and trace.error_code:
            by_error_code[trace.error_code] += 1

    return {
        "totals": _finalize(totals),
        "by_model": {key: _finalize(value) for key, value in by_model.items()},
        "by_protocol": {key: _finalize(value) for key, value in by_protocol.items()},
        "by_prompt": {key: _finalize(value) for key, value in by_prompt.items()},
        "by_error_code": dict(by_error_code),
    }
