package service

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/ecodeclub/mq-api"
	"github.com/gotomicro/ego/core/elog"
	"github.com/userreksai/ecmdb-task/internal/agent/domain"
	"github.com/userreksai/ecmdb-task/internal/grpc/scripts"
	"github.com/userreksai/ecmdb-task/sdk/executor"
)

type Service interface {
	// Receive 接收任务并执行
	// 返回值: (结构化结果, 原始日志, 状态, 错误)
	Receive(ctx context.Context, req domain.ExecuteReceive) (string, string, domain.Status, error)

	// ListHandlers 列出支持的任务处理器详情
	ListHandlers() []executor.HandlerMeta

	// Cancel 终止本实例上正在执行的任务；任务尚未开始时记住终止意图，到达后直接拒绝执行
	Cancel(taskID int64) bool
}

type service struct {
	mq       mq.MQ
	registry *executor.HandlerRegistry
	logger   *elog.Component

	mu        sync.Mutex
	running   map[int64]context.CancelFunc
	cancelled map[int64]time.Time
}

func (s *service) ListHandlers() []executor.HandlerMeta {
	return s.registry.ListMetas()
}

func NewService(mq mq.MQ) Service {
	s := &service{
		mq:        mq,
		registry:  executor.NewHandlerRegistry(),
		logger:    elog.DefaultLogger.With(elog.FieldComponentName("execute.service")),
		running:   map[int64]context.CancelFunc{},
		cancelled: map[int64]time.Time{},
	}

	s.registerHandler(scripts.GetDefaultHandlers()...)
	return s
}

func (s *service) registerHandler(handlers ...executor.TaskHandler) {
	s.registry.Register(handlers...)
}

func (s *service) Receive(ctx context.Context, req domain.ExecuteReceive) (string, string, domain.Status, error) {
	// 1. 查找处理器 (优先使用 Handler，如果没有则退化到使用 Language)
	handlerName := req.Handler
	if handlerName == "" {
		handlerName = req.Language
	}

	h, ok := s.registry.Get(handlerName)
	if !ok {
		return "", "", domain.FAILED, fmt.Errorf("未找到对应的任务处理器: %s", handlerName)
	}

	// 运行上下文：支持远程终止，并按最长执行时间自动结束
	runCtx, cancel, ok := s.begin(ctx, req.TaskId, req.MaxExecutionSeconds)
	if !ok {
		return "", "", domain.FAILED, fmt.Errorf("任务已被终止，未执行")
	}
	defer s.finish(req.TaskId, cancel)

	// 2. 准备输出捕获器
	capLogger := &captureLogger{}

	// 3. 构建参数 map (将分散的各个属性聚合为 Handler 认识的 Context 参数)
	params := map[string]string{
		"code":      req.Code,
		"args":      req.Args,
		"variables": req.Variables,
	}

	// 4. 创建 Context
	taskCtx := executor.NewContextWithLogger(
		runCtx,
		0, // Kafka 模式下暂无 ExecutionID
		req.TaskId,
		"kafka_task", // 任务名称
		handlerName,
		params,
		s.logger,
		capLogger,
	)
	defer taskCtx.Close()

	// 5. 调用 Handler 执行
	err := h.Run(taskCtx)

	// 6. 整理汇总结果
	result := taskCtx.GetResultJson() // 这是来自 FD 3 的纯净数据
	output := capLogger.GetContent()  // 这是来自 Stdout 的执行日志

	if err != nil {
		if errors.Is(runCtx.Err(), context.DeadlineExceeded) {
			err = fmt.Errorf("执行超过最长执行时间 %d 秒，已被结束: %w", req.MaxExecutionSeconds, err)
		}
		return result, output, domain.FAILED, err
	}

	return result, output, domain.SUCCESS, nil
}

// captureLogger 内部实现，用于捕获来自 Handler 的 Log 调用并存入 string 汇总
type captureLogger struct {
	buffer strings.Builder
}

func (c *captureLogger) Log(format string, args ...any) {
	c.buffer.WriteString(fmt.Sprintf(format, args...))
	c.buffer.WriteByte('\n')
}

func (c *captureLogger) Close() {}

func (c *captureLogger) GetContent() string {
	return c.buffer.String()
}

// cancelMemory 终止意图的保留时间：覆盖指令在队列中排队的时间
const cancelMemory = time.Hour

func (s *service) begin(ctx context.Context, taskID int64, maxSeconds int64) (context.Context, context.CancelFunc, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pruneLocked()
	if _, ok := s.cancelled[taskID]; ok {
		delete(s.cancelled, taskID)
		return nil, nil, false
	}
	var (
		runCtx context.Context
		cancel context.CancelFunc
	)
	if maxSeconds > 0 {
		runCtx, cancel = context.WithTimeout(ctx, time.Duration(maxSeconds)*time.Second)
	} else {
		runCtx, cancel = context.WithCancel(ctx)
	}
	s.running[taskID] = cancel
	return runCtx, cancel, true
}

func (s *service) finish(taskID int64, cancel context.CancelFunc) {
	cancel()
	s.mu.Lock()
	delete(s.running, taskID)
	s.mu.Unlock()
}

func (s *service) Cancel(taskID int64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if cancel, ok := s.running[taskID]; ok {
		cancel()
		return true
	}
	s.pruneLocked()
	s.cancelled[taskID] = time.Now()
	return false
}

func (s *service) pruneLocked() {
	now := time.Now()
	for id, at := range s.cancelled {
		if now.Sub(at) > cancelMemory {
			delete(s.cancelled, id)
		}
	}
}
