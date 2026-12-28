import logging
from datetime import datetime, timezone
from typing import Literal
from model.schemas import CallTrace,PromptSelection,Usage
from model.config import calculate_cost

logger = logging.getLogger("llm_gateway")

CALL_TRACES: list[CallTrace] = []

def record_trace(
    request_id: str,
    requested_model: str,
    actual_model: str | None,
    prompt: PromptSelection | None,
    usage: Usage,
    latency_ms: int,
    attempts: int,
    status: Literal["success", "failed"],
    error_code: str | None = None,
    first_token_latency_ms: int | None = None,
    protocol: str | None = None,
) -> None:
    # 留存调用元数据，支持成本、延迟、首 Token 延迟、协议和模板版本治理。
    trace = CallTrace(
        request_id=request_id,
        timestamp=datetime.now(timezone.utc),
        requested_model=requested_model,
        actual_model=actual_model,
        prompt_name=prompt.name if prompt else None,
        prompt_version=prompt.version if prompt else None,
        input_tokens=usage.input_tokens,
        output_tokens=usage.output_tokens,
        cached_tokens=usage.cached_tokens,
        reasoning_tokens=usage.reasoning_tokens,
        cache_creation_tokens=usage.cache_creation_tokens,
        usage_known=usage.usage_known,
        cost_usd=calculate_cost(actual_model, usage) if actual_model else 0,
        latency_ms=latency_ms,
        first_token_latency_ms=first_token_latency_ms,
        protocol=protocol,
        attempts=attempts,
        status=status,
        error_code=error_code,
    )
    CALL_TRACES.append(trace)
    logger.info("llm_call_trace=%s", trace.model_dump_json())
