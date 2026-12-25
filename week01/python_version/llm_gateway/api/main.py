from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, StreamingResponse
from model.schemas import CallTrace,GatewayError,LLMRequest,LLMResponse,PromptTemplateView
from model.config import validate_model
from service.gateway_service import call_with_fallback,stream_with_fallback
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


@app.post("/v1/llm", response_model=LLMResponse)
async def create_llm_response(request: LLMRequest) -> LLMResponse:
    # FastAPI 在入口校验请求、在 response_model 校验统一响应出口。
    if request.stream:
        raise GatewayError("invalid_request", "流式请求请使用 /v1/llm/stream", 400)
    return await call_with_fallback(request)


@app.post("/v1/llm/stream")
async def create_stream(request: LLMRequest) -> StreamingResponse:
    # 提供独立流式入口，明确禁止与 Structured Output 混用。
    if request.response_schema is not None:
        raise GatewayError("unsupported_combination", "流式输出不支持 response_schema", 400)
    validate_model(request.model, None)
    return StreamingResponse(stream_with_fallback(request), media_type="text/event-stream")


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
