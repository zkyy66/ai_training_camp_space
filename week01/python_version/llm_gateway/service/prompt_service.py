import json
import re
from pathlib import Path
from string import Template
from model.schemas import GatewayError, LLMRequest, PromptMessage, PromptSelection, PromptTemplate, PromptTemplateView

TEMPLATES_PATH = Path(__file__).resolve().parent.parent / "prompts" / "templates.json"
_VARIABLE_PATTERN = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")


def load_prompt_templates(path: Path = TEMPLATES_PATH) -> dict[tuple[str, str], PromptTemplate]:
    # 模板外置在 prompts/templates.json，按 (name, version) 索引，避免硬编码在配置里。
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(raw, list):
            raise ValueError("模板文件顶层必须是数组")
        templates: dict[tuple[str, str], PromptTemplate] = {}
        for item in raw:
            tpl = PromptTemplate.model_validate(item)
            key = (tpl.name, tpl.version)
            if key in templates:
                raise ValueError(f"模板重复: {tpl.name}:{tpl.version}")
            templates[key] = tpl
        return templates
    except (OSError, ValueError, TypeError) as exc:
        raise GatewayError("prompt_template_invalid", f"Prompt 模板文件不合法: {exc}", 500) from exc


PROMPT_TEMPLATES = load_prompt_templates()


def list_prompt_templates(
    name: str | None = None,
    version: str | None = None,
) -> list[PromptTemplateView]:
    # 返回所有模板及其 ${var} 占位符，供 /v1/prompts 展示与验收。
    views = [
        PromptTemplateView(
            name=tpl.name,
            version=tpl.version,
            system_template=tpl.system_template,
            variables=list(dict.fromkeys(_VARIABLE_PATTERN.findall(tpl.system_template))),
        )
        for (tpl_name, tpl_version), tpl in sorted(PROMPT_TEMPLATES.items())
        if (name is None or tpl_name == name) and (version is None or tpl_version == version)
    ]
    return views


def build_messages(request: LLMRequest) -> list[PromptMessage]:
    # 将模板系统消息统一注入调用上下文，避免 Prompt 分散在各个 Agent 中。
    if request.prompt is None:
        return request.messages
    return [render_prompt(request.prompt), *request.messages]


def render_prompt(selection: PromptSelection) -> PromptMessage:
    template = PROMPT_TEMPLATES.get((selection.name, selection.version))
    if template is None:
        raise GatewayError("unknown_prompt_template", "Prompt 模板不存在", 400)
    try:
        content = Template(template.system_template).substitute(selection.variables)
    except KeyError as exc:
        raise GatewayError("missing_prompt_variable", f"缺少 Prompt 变量: {exc.args[0]}", 400) from exc
    return PromptMessage(role="system", content=content)
