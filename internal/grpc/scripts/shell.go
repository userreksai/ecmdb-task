package scripts

import (
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"regexp"
	"strings"

	"github.com/userreksai/ecmdb-task/sdk/executor"
)

// ShellTaskHandler Shell 任务处理器
type ShellTaskHandler struct {
	executor *ScriptExecutor
}

func NewShellTaskHandler() *ShellTaskHandler {
	return &ShellTaskHandler{
		executor: NewScriptExecutor(
			"shell",
			"scripts-*.sh",
			createShellCmd,
			prepareShellVars,
		),
	}
}

func (h *ShellTaskHandler) Name() string {
	return "shell"
}

func (h *ShellTaskHandler) Desc() string {
	return "执行 Shell 脚本命令的基础处理器"
}

func (h *ShellTaskHandler) Metadata() []executor.Parameter {
	return []executor.Parameter{
		{
			Key:      "code",
			Desc:     "脚本代码内容",
			Required: true,
			Bindings: map[string]executor.Binding{
				"static": &executor.BindingOption{
					Label:       "手动输入",
					Placeholder: "请输入 Shell 脚本代码...",
					Component:   "code-editor",
					Config:      map[string]string{"language": "shell"},
				},
				"codebook": &executor.BindingOption{
					Label:       "脚本库引用",
					Placeholder: "请选择脚本库...",
					Component:   "codebook-picker",
					Resolver: func(ctx *executor.Context, value string) (string, error) {
						// NOTE: 后续可接入 codebook-picker 对应的解析逻辑 (RPC 调用)
						return value, nil
					},
				},
			},
		},
		{
			Key:      "args",
			Desc:     "脚本执行参数",
			Required: false,
			Bindings: map[string]executor.Binding{
				"static": &executor.BindingOption{
					Label:       "参数内容 (JSON)",
					Placeholder: `{"name": "zhangsan", "age": 18}`,
					Component:   "code-editor",
					Config:      map[string]string{"language": "json"},
				},
			},
		},
		{
			Key:      "variables",
			Desc:     "环境变量",
			Required: false,
			Bindings: map[string]executor.Binding{
				"static": &executor.BindingOption{
					Label:       "手动输入",
					Placeholder: `[{"key": "K1", "value": "V1", "secret": false}]`,
					Component:   "kv-input",
				},
				"runner": &executor.BindingOption{
					Label:       "执行单元引用",
					Placeholder: "请选择执行单元...",
					Component:   "runner-picker",
					Resolver: func(ctx *executor.Context, value string) (string, error) {
						// NOTE: 后续可接入 runner-picker 对应的解析逻辑 (RPC 调用)
						return value, nil
					},
				},
			},
		},
	}
}

func (h *ShellTaskHandler) Run(ctx *executor.Context) error {
	return h.executor.Run(ctx)
}

// ---------------------------
// Shell 特定逻辑
// ---------------------------

func createShellCmd(ctx context.Context, codeFile string, args string, varsFile string) (*exec.Cmd, error) {
	shell := "/bin/bash"
	if _, err := exec.LookPath(shell); err != nil {
		shell = "/bin/sh"
	}
	// 使用 -e 开启 fail-fast 模式，确保脚本中任一命令失败即停止并返回非零退出码
	return exec.CommandContext(ctx, shell, "-e", codeFile, args, varsFile), nil
}

// shellIdentifier 合法的 Shell 变量名
var shellIdentifier = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// prepareShellVars 将 JSON 变量转换为可被 source 的 KEY='VALUE' 临时文件（权限 0600，执行后删除）。
// 值统一用单引号包裹并转义内部单引号：值中的空格、$、反引号等不会被 Shell 解释，也无法注入命令。
func prepareShellVars(varsJSON string) (string, string, error) {
	if varsJSON == "" {
		return "", "", nil
	}

	var variables []struct {
		Key   string `json:"key"`
		Value string `json:"value"`
	}
	if err := json.Unmarshal([]byte(varsJSON), &variables); err != nil {
		return "", "", err
	}

	var content strings.Builder
	for _, v := range variables {
		if !shellIdentifier.MatchString(v.Key) {
			return "", "", fmt.Errorf("变量名 %q 不是合法的 Shell 变量名（只能包含字母、数字、下划线，且不能以数字开头）", v.Key)
		}
		content.WriteString(v.Key)
		content.WriteString("=")
		content.WriteString(shellQuote(v.Value))
		content.WriteString("\n")
	}

	file, err := createTempFile("scripts-*.vars", []byte(content.String()), 0o600)
	if err != nil {
		return "", "", err
	}
	return file, file, nil
}

// shellQuote 用单引号安全包裹任意字符串
func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}
