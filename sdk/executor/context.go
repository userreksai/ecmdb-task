package executor

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"strconv"
	"sync"

	reporterv1 "github.com/userreksai/ecmdb-task/api/proto/gen/etask/reporter/v1"
	"github.com/userreksai/ecmdb-task/pkg/varcrypt"
	"github.com/gotomicro/ego/core/elog"
)

type Variable struct {
	Key    string `json:"key"`
	Value  string `json:"value"`
	Secret bool   `json:"secret"`
}

type Parameter struct {
	Key      string             `json:"key"`
	Desc     string             `json:"desc"`
	Secret   bool               `json:"secret"` // 是否是加密参数
	Required bool               `json:"required"`
	Bindings map[string]Binding `json:"bindings"` // 支持的绑定能力映射
	Default  string             `json:"default"`  // 默认值
}

// Binding 参数绑定接口
type Binding interface {
	// Resolve 根据原始值解析并返回真实参数内容
	Resolve(ctx *Context, value string) (string, error)
}

// BindingOption 基础参数绑定选项实现 (保留 UI 渲染配置能力)
type BindingOption struct {
	Label       string            `json:"label"`       // 展示给用户的选项名称，如 "手动输入"、"脚本库引用"
	Placeholder string            `json:"placeholder"` // 占位符， 示例
	Component   string            `json:"component"`   // UI 渲染控件提示: input, code-editor, codebook-picker, host-selector 等
	Config      map[string]string `json:"config"`      // 扩展配置提示 (比如支持的语言, 展示风格等)

	// Resolver 可选：快速定义解析逻辑的闭包，若不为 nil 则 Resolve 方法会优先调用它
	Resolver func(ctx *Context, value string) (string, error) `json:"-"`
}

// Resolve 实现 Binding 接口
func (b *BindingOption) Resolve(ctx *Context, value string) (string, error) {
	if b.Resolver != nil {
		return b.Resolver(ctx, value)
	}
	// 默认直接返回原值（对应 static 模式）
	return value, nil
}

// TaskHandler 任务处理函数接口
type TaskHandler interface {
	// Name 处理器名称
	Name() string
	// Desc 处理器功能详情信息
	Desc() string
	// Metadata 处理器支持的参数列表
	Metadata() []Parameter
	// Run 处理器具体执行
	Run(*Context) error
}

// HandlerMeta 处理器元数据 (用于序列化和展示)
type HandlerMeta struct {
	Name     string      `json:"name"`
	Desc     string      `json:"desc"`
	Metadata []Parameter `json:"metadata"`
}

// Context 任务执行上下文
type Context struct {
	ctx         context.Context // 任务执行的原生上下文，承载多租户及业务 ID
	ExecutionID int64
	TaskID      int64
	TaskName    string
	HandlerName string
	Params      map[string]string
	Metadata    map[string]string

	// 处理器定义的参数元数据
	parameters []Parameter

	// 结果流处理模块
	results map[string]any
	resLock sync.RWMutex

	// 内部字段
	reporter reporterv1.ReporterServiceClient
	logger   *elog.Component

	// 日志模块
	taskLogger TaskLogger

	// masks 敏感变量明文，日志与结果中出现时替换为 [MASKED]
	masks []string
	// initErr 上下文初始化失败原因（如敏感变量无法解密），执行前必须检查
	initErr error
}

// Err 返回上下文初始化错误；非空时不应执行处理器
func (c *Context) Err() error { return c.initErr }

// prepareVariables 解密 variables 参数中的敏感值（调度端以 varcrypt 加密传输），并收集脱敏列表。
// 解密失败时把参数中的密文清空，避免处理器误把密文当作真实值使用。
func prepareVariables(params map[string]string) ([]string, error) {
	raw, ok := params["variables"]
	if !ok {
		return nil, nil
	}
	plain, secrets, err := varcrypt.DecryptJSON(raw)
	if err != nil {
		params["variables"] = ""
		return nil, fmt.Errorf("解析执行变量失败: %w", err)
	}
	params["variables"] = plain
	return secrets, nil
}

// maskSecrets 把文本中的敏感值替换为 [MASKED]
func maskSecrets(text string, masks []string) string {
	for _, m := range masks {
		if m != "" {
			text = strings.ReplaceAll(text, m, "[MASKED]")
		}
	}
	return text
}

// maskingLogger 为非 gRPC 模式（如 Kafka Agent）的日志记录器补上脱敏
type maskingLogger struct {
	inner TaskLogger
	masks []string
}

func (l *maskingLogger) Log(format string, args ...any) {
	l.inner.Log("%s", maskSecrets(fmt.Sprintf(format, args...), l.masks))
}

func (l *maskingLogger) Close() { l.inner.Close() }

// Context 返回原生的 context.Context，完美透传了多租户和业务 ID
func (c *Context) Context() context.Context {
	if c.ctx == nil {
		return context.Background()
	}
	return c.ctx
}

// NewContext 创建上下文 (供 gRPC 模式使用)
func NewContext(ctx context.Context, eid int64, taskID int64, taskName, handlerName string, params map[string]string,
	parameters []Parameter, reporter reporterv1.ReporterServiceClient, logger *elog.Component) *Context {

	if params == nil {
		params = map[string]string{}
	}
	masks, initErr := prepareVariables(params)

	return &Context{
		ctx:         ctx,
		ExecutionID: eid,
		TaskID:      taskID,
		TaskName:    taskName,
		HandlerName: handlerName,
		Params:      params,
		parameters:  parameters,
		results:     make(map[string]any),
		reporter:    reporter,
		logger:      logger,
		taskLogger:  newTaskLogger(ctx, eid, reporter, logger, masks),
		masks:       masks,
		initErr:     initErr,
	}
}

// NewContextWithLogger 创建带有指定 Logger 的上下文 (供 Kafka 等非 gRPC 模式使用)
func NewContextWithLogger(ctx context.Context, eid, taskID int64, taskName, handlerName string, params map[string]string,
	logger *elog.Component, taskLogger TaskLogger) *Context {
	if params == nil {
		params = map[string]string{}
	}
	masks, initErr := prepareVariables(params)
	if len(masks) > 0 && taskLogger != nil {
		taskLogger = &maskingLogger{inner: taskLogger, masks: masks}
	}
	return &Context{
		ctx:         ctx,
		ExecutionID: eid,
		TaskID:      taskID,
		TaskName:    taskName,
		HandlerName: handlerName,
		Params:      params,
		results:     make(map[string]any),
		logger:      logger,
		taskLogger:  taskLogger,
		masks:       masks,
		initErr:     initErr,
	}
}

// AddResult 合并部分结果数据
func (c *Context) AddResult(data map[string]any) {
	c.resLock.Lock()
	defer c.resLock.Unlock()

	for k, v := range data {
		c.results[k] = v
	}
}

// SetResult 设置单个结果键值对
func (c *Context) SetResult(key string, value any) {
	c.resLock.Lock()
	defer c.resLock.Unlock()
	c.results[key] = value
}

// SetResults 批量设置结果（替换现有结果）
func (c *Context) SetResults(data map[string]any) {
	c.resLock.Lock()
	defer c.resLock.Unlock()
	c.results = data
}

// GetResultJson 获取最终合并后的结果 JSON 字符串
func (c *Context) GetResultJson() string {
	c.resLock.RLock()
	defer c.resLock.RUnlock()

	if len(c.results) == 0 {
		return ""
	}

	bytes, err := json.Marshal(c.results)
	if err != nil {
		c.logger.Error("序列化任务结果失败", elog.FieldErr(err))
		return ""
	}
	// 结果会回传到流程、展示在页面上，同样需要脱敏
	return maskSecrets(string(bytes), c.masks)
}

// Log 记录日志 (代理给 taskLogger)
func (c *Context) Log(format string, args ...any) {
	c.taskLogger.Log(format, args...)
}

// Close 关闭 Context，清理资源
func (c *Context) Close() {
	if c.taskLogger != nil {
		c.taskLogger.Close()
	}
}

// Param 获取字符串参数
func (c *Context) Param(key string) string {
	return c.Params[key]
}

// GetResolvedParam 根据元数据模式解析并获取真实参数值
func (c *Context) GetResolvedParam(key string) (string, error) {
	rawVal := c.Params[key]
	mode := c.Metadata[key]

	// 1. 查找对应的参数定义
	var param *Parameter
	for i := range c.parameters {
		if c.parameters[i].Key == key {
			param = &c.parameters[i]
			break
		}
	}

	// 2. 如果没有定义，或者没有选定模式，默认返回原值
	if param == nil || mode == "" {
		return rawVal, nil
	}

	// 3. 查找当前模式对应的解析器
	if binding, ok := param.Bindings[mode]; ok {
		return binding.Resolve(c, rawVal)
	}

	// 4. 兜底返回原值
	return rawVal, nil
}

// ParamInt 获取整数参数
func (c *Context) ParamInt(key string) int {
	val := c.Params[key]
	if val == "" {
		return 0
	}
	i, err := strconv.Atoi(val)
	if err != nil {
		c.logger.Warn("参数解析为整数失败", elog.String("key", key), elog.String("value", val), elog.FieldErr(err))
		return 0
	}
	return i
}

// ParamInt64 获取 int64 参数
func (c *Context) ParamInt64(key string) int64 {
	val := c.Params[key]
	if val == "" {
		return 0
	}
	i, err := strconv.ParseInt(val, 10, 64)
	if err != nil {
		c.logger.Warn("参数解析为 int64 失败", elog.String("key", key), elog.String("value", val), elog.FieldErr(err))
		return 0
	}
	return i
}

// ParamBool 获取布尔参数
func (c *Context) ParamBool(key string) bool {
	val := c.Params[key]
	if val == "" {
		return false
	}
	b, err := strconv.ParseBool(val)
	if err != nil {
		c.logger.Warn("参数解析为布尔值失败", elog.String("key", key), elog.String("value", val), elog.FieldErr(err))
		return false
	}
	return b
}

// ReportProgress 上报进度 (可选)
func (c *Context) ReportProgress(progress int) error {
	if progress < 0 {
		progress = 0
	}
	if progress > 100 {
		progress = 100
	}

	c.logger.Debug("进度上报", elog.Int("progress", progress))
	return nil
}

// BindPayload 从 Params["payload"] 中解析 JSON 到 v (通常用于复杂对象)
func (c *Context) BindPayload(v any) error {
	val, ok := c.Params["payload"]
	if !ok || val == "" {
		return nil
	}
	return json.Unmarshal([]byte(val), v)
}

// Logger 获取日志组件
func (c *Context) Logger() *elog.Component {
	return c.logger.With(
		elog.Int64("executionID", c.ExecutionID),
		elog.Int64("taskID", c.TaskID),
		elog.String("taskName", c.TaskName),
	)
}
