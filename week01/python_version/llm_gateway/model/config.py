from typing import Literal,Any
from dataclasses import dataclass
from pathlib import Path
import os
from model.schemas import PromptTemplate,Usage,GatewayError
from service.adapters.base import ProtocolType,Provider

# 从项目根目录的 .env 加载凭据与端点配置，密钥不写进源码。
try:
    from dotenv import load_dotenv
    load_dotenv(Path(__file__).resolve().parent.parent / ".env")
except ImportError:
    pass

@dataclass(frozen=True)
class ModelConfig:
    provider_model: str
    base_url: str
    api_key_env: str
    protocol: ProtocolType
    supports_structured_output: bool
    structured_output_mode: Literal["json_schema", "json_object"] = "json_schema"
    fallback_model: str | None = None
    rpm: int = 60


DEEPSEEK_BASE_URL = os.getenv("DEEPSEEK_BASE_URL", "https://api.deepseek.com")

MODEL_CONFIGS = {
    "deepseek-v4-pro": ModelConfig(
        provider_model=os.getenv("PRO_PROVIDER_MODEL", "deepseek-v4-pro"),
        base_url=DEEPSEEK_BASE_URL,
        api_key_env="DEEPSEEK_API_KEY",
        protocol="openai_responses",
        supports_structured_output=True,
        structured_output_mode="json_schema",
        rpm=int(os.getenv("PRO_RPM", "60")),
    ),
    "deepseek-v4-flash": ModelConfig(
        provider_model=os.getenv("FLASH_PROVIDER_MODEL", "deepseek-flash"),
        base_url=DEEPSEEK_BASE_URL,
        api_key_env="DEEPSEEK_API_KEY",
        protocol="anthropic_messages",
        supports_structured_output=True,
        structured_output_mode="json_schema",
        rpm=int(os.getenv("FLASH_RPM", "60")),
    ),
}
PROMPT_TEMPLATES = {
    ("knowledge_decision", "v1"): PromptTemplate(
        name="knowledge_decision",
        version="v1",
        system_template="你是${product_name}的知识库决策器。资料不足时搜索，资料充分时结束回答。不得编造制度内容。",
    )
}

# 示意单价（USD / 百万 Token），实际计费以官方价格校准。
PRICE_PER_MILLION = {
    "deepseek-v4-pro": {"input": 1.0, "output": 4.0},
    "deepseek-v4-flash": {"input": 0.8, "output": 3.2},
}

def validate_model(model:str,response_schema:dict[str, Any] | None) -> ModelConfig:
    config = MODEL_CONFIGS.get(model)
    if config is None:
        raise GatewayError("unknown_model", "模型不在 Gateway 允许列表中", 400)
    if response_schema is not None and not config.supports_structured_output:
        raise GatewayError("structured_output_unsupported", "模型不支持 Structured Output", 400)
    return config
def calculate_cost(model: str, usage: Usage) -> float:
    # 按实际模型和输入输出 Token 计算本次调用成本。
    price = PRICE_PER_MILLION.get(model, {"input": 0.0, "output": 0.0})
    return (usage.input_tokens * price["input"] + usage.output_tokens * price["output"]) / 1_000_000
