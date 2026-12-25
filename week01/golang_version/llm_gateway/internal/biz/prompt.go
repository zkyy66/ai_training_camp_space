package biz

import (
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"sort"
	"strings"
)

// promptVariablePattern matches the ${var} placeholders used in templates.
var promptVariablePattern = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)

// PromptTemplate is one externalized prompt template as stored in
// prompts/templates.json. Templates are keyed by (Name, Version) so callers can
// pin a version and compare revisions side by side.
type PromptTemplate struct {
	Name           string `json:"name"`
	Version        string `json:"version"`
	SystemTemplate string `json:"system_template"`
}

// Variables returns the distinct placeholder names in first-appearance order.
func (t PromptTemplate) Variables() []string {
	matches := promptVariablePattern.FindAllStringSubmatch(t.SystemTemplate, -1)
	seen := make(map[string]struct{}, len(matches))
	variables := make([]string, 0, len(matches))
	for _, match := range matches {
		name := match[1]
		if _, ok := seen[name]; ok {
			continue
		}
		seen[name] = struct{}{}
		variables = append(variables, name)
	}
	return variables
}

// PromptSelection references a stored template and supplies its variables.
type PromptSelection struct {
	Name      string
	Version   string
	Variables map[string]string
}

type promptKey struct {
	name    string
	version string
}

// PromptLibrary is an immutable in-memory index over the template file. It is
// built once at startup and safe for concurrent reads.
type PromptLibrary struct {
	templates map[promptKey]PromptTemplate
	keys      []promptKey // sorted by (name, version)
}

// LoadPromptLibrary reads and validates the external template JSON file. A
// missing or malformed file is a startup error: the gateway cannot serve
// prompt references without it.
func LoadPromptLibrary(path string) (*PromptLibrary, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, PromptTemplateInvalid(fmt.Sprintf("读取 %s 失败: %v", path, err))
	}
	var items []PromptTemplate
	if err := json.Unmarshal(raw, &items); err != nil {
		return nil, PromptTemplateInvalid(fmt.Sprintf("%s 不是合法的模板数组: %v", path, err))
	}
	library := &PromptLibrary{
		templates: make(map[promptKey]PromptTemplate, len(items)),
		keys:      make([]promptKey, 0, len(items)),
	}
	for i, item := range items {
		if strings.TrimSpace(item.Name) == "" || strings.TrimSpace(item.Version) == "" || item.SystemTemplate == "" {
			return nil, PromptTemplateInvalid(fmt.Sprintf("第 %d 个模板缺少 name/version/system_template", i))
		}
		key := promptKey{name: item.Name, version: item.Version}
		if _, duplicate := library.templates[key]; duplicate {
			return nil, PromptTemplateInvalid(fmt.Sprintf("模板重复: %s:%s", item.Name, item.Version))
		}
		library.templates[key] = item
		library.keys = append(library.keys, key)
	}
	sort.Slice(library.keys, func(i, j int) bool {
		if library.keys[i].name != library.keys[j].name {
			return library.keys[i].name < library.keys[j].name
		}
		return library.keys[i].version < library.keys[j].version
	})
	return library, nil
}

// List returns templates sorted by (name, version), optionally filtered by
// exact name and/or version. Empty filters match everything.
func (l *PromptLibrary) List(name, version string) []PromptTemplate {
	out := make([]PromptTemplate, 0, len(l.keys))
	for _, key := range l.keys {
		if name != "" && key.name != name {
			continue
		}
		if version != "" && key.version != version {
			continue
		}
		out = append(out, l.templates[key])
	}
	return out
}

// Render resolves a template reference into the system message that is
// prepended to the caller's messages. Every placeholder must have a value;
// the first missing one is reported as missing_prompt_variable.
func (l *PromptLibrary) Render(selection *PromptSelection) (PromptMessage, error) {
	if selection == nil {
		return PromptMessage{}, UnknownPromptTemplate("", "")
	}
	template, ok := l.templates[promptKey{name: selection.Name, version: selection.Version}]
	if !ok {
		return PromptMessage{}, UnknownPromptTemplate(selection.Name, selection.Version)
	}
	missing := ""
	content := promptVariablePattern.ReplaceAllStringFunc(template.SystemTemplate, func(match string) string {
		name := promptVariablePattern.FindStringSubmatch(match)[1]
		value, ok := selection.Variables[name]
		if !ok {
			if missing == "" {
				missing = name
			}
			return match
		}
		return value
	})
	if missing != "" {
		return PromptMessage{}, MissingPromptVariable(missing)
	}
	return PromptMessage{Role: "system", Content: content}, nil
}
