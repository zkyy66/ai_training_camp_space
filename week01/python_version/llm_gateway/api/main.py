from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, StreamingResponse
from model.schemas import CallTrace,GatewayError,LLMRequest,LLMResponse,PromptTemplateView
from service.gateway_service import call_with_fallback,prepare_stream
from service.metrics import get_metrics
from service.prompt_service import list_prompt_templates
from service.trace_service import CALL_TRACES

app = FastAPI(title="Agent LLM Gateway", version="0.0.1")


@app.exception_handler(GatewayError)
async def gateway_error_handler(request: Request, exc: GatewayError) -> JSONResponse:
    # 统一错误码出口；限流错误附带 Retry-After。
    headers = {"Retry-After": str(exc.retry_after)} if exc.retry_after is not None else None
    return JSONResponse(
        status_code=exc.status_code,
        content={"detail": {"code": exc.code, "message": exc.message}},
        headers=headers,
    )


@app.exception_handler(RequestValidationError)
async def validation_error_handler(request: Request, exc: RequestValidationError) -> JSONResponse:
    return JSONResponse(
        status_code=422,
        content={"detail": {"code": "invalid_request", "message": str(exc)}},
    )


async def _open_stream(request: LLMRequest) -> StreamingResponse:
    # 预检在构造 StreamingResponse 之前完成，失败走统一错误信封而不是 SSE failed 帧。
    session = await prepare_stream(request)
    return StreamingResponse(
        session.events(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@app.post("/v1/llm", response_model=LLMResponse)
async def create_llm_response(request: LLMRequest):
    # 统一入口：stream=true 时按 SSE 返回，否则走非流式 JSON。
    # FastAPI 对直接返回的 Response 实例跳过 response_model 校验。
    if request.stream:
        return await _open_stream(request)
    return await call_with_fallback(request)


@app.post("/v1/llm/stream")
async def create_stream(request: LLMRequest) -> StreamingResponse:
    # 兼容别名：与 /v1/llm 的 stream=true 分支共用预检与事件流（含 stream+schema 校验）。
    return await _open_stream(request)


@app.get("/v1/prompts", response_model=list[PromptTemplateView])
async def list_prompts(name: str | None = None, version: str | None = None) -> list[PromptTemplateView]:
    # 暴露外置模板库中可用的模板、版本与变量，便于验收「模板存储」。
    return list_prompt_templates(name=name, version=version)


@app.get("/v1/traces", response_model=list[CallTrace])
async def list_traces() -> list[CallTrace]:
    # 暴露调用审计记录，供成本分析与故障排查使用。
    return CALL_TRACES


@app.get("/v1/metrics")
async def metrics_summary() -> dict:
    # 按模型、协议、模板、错误码分类统计 Token 消耗、延迟与首 Token 延迟。
    return get_metrics()
