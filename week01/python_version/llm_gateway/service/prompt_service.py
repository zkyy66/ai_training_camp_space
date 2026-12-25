from string import Template
from model.schemas import GatewayError,LLMRequest,PromptMessage,PromptSelection
from model.config import PROMPT_TEMPLATES


def build_messages(request: LLMRequest) -> list[PromptMessage]:
    # 将模板系统消息统一注入调用上下文，避免 Prompt 分散在各个 Agent 中。
    if request.prompt is None:
        return request.messages
    return [render_prompt(request.prompt), *request.messages]


def render_prompt(selection:PromptSelection) -> PromptMessage:
    template = PROMPT_TEMPLATES.get((selection.name,selection.version))
    if template is None:
        raise GatewayError("unknown_prompt_template", "Prompt 模板不存在", 400)
    try:
        content = Template(template.system_template).substitute(selection.variables)
    except KeyError as exc:
        raise GatewayError("missing_prompt_variable", f"缺少 Prompt 变量: {exc.args[0]}", 400) from exc
    return PromptMessage(role="system",content=content)
