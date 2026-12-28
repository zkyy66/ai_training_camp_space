#在 Pydantic v2 里，Field() 只要没给 default，就是必填。
from typing import Literal,Any
from datetime import datetime
from pydantic import BaseModel, ConfigDict, Field, model_validator


class PromptMessage(BaseModel):
    model_config = ConfigDict(extra="forbid")
    role:Literal["system","user","assistant"] #Literal 限定字段只能取哪几个固定值，管的是取值集合：只能从固定几个值里选
    content:str = Field(min_length=1,max_length=1_00_00)#Field 管的是约束规则：长度、范围、正则、默认值、是否必填；... 表示必填；min_length=1 表示不能是空字符串

# 提示词模版
class PromptSelection(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name:str = Field(min_length=1,max_length=1_00)
    version:str = Field(min_length=1,max_length=50)
    variables:dict[str,str] = Field(default_factory=dict)

class PromptTemplate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name:str
    version:str
    system_template:str

class PromptTemplateView(BaseModel):
    # 对外展示模板及其所需变量，便于验收「模板存储」与版本引用。
    model_config = ConfigDict(extra="forbid")
    name:str
    version:str
    system_template:str
    variables:list[str]

class LLMRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    model:str = Field(min_length=1,max_length=100)
    messages:list[PromptMessage] = Field(min_length=1,max_length=100)
    stream:bool = False
    response_schema:dict[str,Any] | None = None #就是「可选参数，不传为 None，传就传一个 key 是字符串、value 随便的字典」。
    response_format:dict[str,Any] | None = None #训练要求字段名别名，统一映射到 response_schema。
    timeout_seconds:float = Field(default=30,gt=0,le=120)
    prompt:PromptSelection | None = None #prompt 不是随便一个字典，而是嵌套的模型对象。传进来的是 JSON 字典时，Pydantic 会自动把它转成 PromptSelection 实例
    #@field_validator：只校验单个字段，比如 timeout_seconds > 0
    #@model_validator：校验整个模型，适合「A 和 B 不能同时出现」「A 有值时 B 必填」这类跨字段规则
    @model_validator(mode="after")
    def check_supported_combination(self) -> "LLMRequest":
        if self.response_format is not None:
            fmt = self.response_format
            if fmt.get("type") == "json_schema" and isinstance(fmt.get("json_schema"), dict):
                fmt = fmt["json_schema"].get("schema", fmt)
            if self.response_schema is not None and self.response_schema != fmt:
                raise ValueError("response_schema 与 response_format 不能同时指定不同内容")
            self.response_schema = fmt
            self.response_format = None
        return self

class Usage(BaseModel):
    model_config = ConfigDict(extra="forbid")
    input_tokens: int = Field(ge=0)
    output_tokens: int = Field(ge=0)
    # Subsets of input/output reported by upstream protocols. cache_* is part of
    # input_tokens, reasoning_tokens is part of output_tokens; they are split
    # dimensions, not additive ones, so cost still uses input/output only.
    cached_tokens: int = Field(default=0, ge=0)
    reasoning_tokens: int = Field(default=0, ge=0)
    cache_creation_tokens: int = Field(default=0, ge=0)
    # False means the upstream did not report usage at all; the counters are 0
    # placeholders in that case, not a reported zero. Partial stream failures
    # keep usage_known=True with the fields the upstream already reported.
    usage_known: bool = True

    @classmethod
    def unknown(cls) -> "Usage":
        return cls(input_tokens=0, output_tokens=0, usage_known=False)

class LLMResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")
    request_id:str
    model:str
    content:str
    parsed:dict[str,Any] | list[Any] | None = None
    usage:Usage
    latency_ms:int = Field(ge=0)
    attempts:int = Field(ge=1)

class CallTrace(BaseModel):
    model_config = ConfigDict(extra="forbid")
    request_id: str
    timestamp: datetime
    requested_model: str
    actual_model: str | None = None
    prompt_name: str | None = None
    prompt_version: str | None = None
    input_tokens: int = Field(ge=0)
    output_tokens: int = Field(ge=0)
    cached_tokens: int = Field(default=0, ge=0)
    reasoning_tokens: int = Field(default=0, ge=0)
    cache_creation_tokens: int = Field(default=0, ge=0)
    usage_known: bool = True
    cost_usd: float = Field(ge=0)
    latency_ms: int = Field(ge=0)
    first_token_latency_ms: int | None = None
    protocol: str | None = None
    attempts: int = Field(ge=0)
    status: Literal["success", "failed"]
    error_code: str | None = None

class GatewayError(Exception):
    def __init__(self, code:str,message:str,status_code:int=502,retry_after:int|None=None) -> None:
        self.code = code
        self.message = message
        self.status_code = status_code
        self.retry_after = retry_after
        super().__init__(message)
