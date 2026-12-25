from typing import TYPE_CHECKING
from model.schemas import GatewayError
from service.adapters.base import ProtocolType, Provider

if TYPE_CHECKING:
    from model.config import ModelConfig

PROVIDER_REGISTRY: dict[ProtocolType, type[Provider]] = {}
_PROVIDER_INSTANCES: dict[ProtocolType, Provider] = {}


def register_provider(protocol: ProtocolType, provider_cls: type[Provider]) -> None:
    # 适配器模块在导入时注册自己，工厂与具体协议实现解耦。
    PROVIDER_REGISTRY[protocol] = provider_cls
    _PROVIDER_INSTANCES.pop(protocol, None)


def get_provider(config: "ModelConfig") -> Provider:
    provider_cls = PROVIDER_REGISTRY.get(config.protocol)
    if provider_cls is None:
        raise GatewayError(
            "adapter_not_registered",
            f"协议 {config.protocol} 尚未注册适配器",
            503,
        )
    if config.protocol not in _PROVIDER_INSTANCES:
        _PROVIDER_INSTANCES[config.protocol] = provider_cls()
    return _PROVIDER_INSTANCES[config.protocol]


def get_provider_for_model(model: str) -> tuple["ModelConfig", Provider]:
    from model.config import validate_model

    config = validate_model(model, None)
    return config, get_provider(config)
