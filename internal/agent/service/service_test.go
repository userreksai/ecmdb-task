package service

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/userreksai/ecmdb-task/internal/agent/domain"
)

func newTestService() *service {
	return &service{running: map[int64]context.CancelFunc{}, cancelled: map[int64]time.Time{}}
}

func TestCancelRunningTask(t *testing.T) {
	s := newTestService()
	ctx, cancel, ok := s.begin(context.Background(), -1, 0)
	require.True(t, ok)
	defer s.finish(-1, cancel)

	assert.True(t, s.Cancel(-1), "正在执行的任务应被终止")
	assert.ErrorIs(t, ctx.Err(), context.Canceled)
}

func TestCancelBeforeStart(t *testing.T) {
	s := newTestService()
	assert.False(t, s.Cancel(-2), "本实例没有在执行，只记录终止意图")
	_, _, ok := s.begin(context.Background(), -2, 0)
	assert.False(t, ok, "终止意图先到时，任务到达后不再执行")

	_, cancel, ok := s.begin(context.Background(), -2, 0)
	assert.True(t, ok, "终止意图只生效一次")
	s.finish(-2, cancel)
}

func TestMaxExecutionTimeout(t *testing.T) {
	s := newTestService()
	ctx, cancel, ok := s.begin(context.Background(), -3, 1)
	require.True(t, ok)
	defer s.finish(-3, cancel)
	select {
	case <-ctx.Done():
	case <-time.After(3 * time.Second):
		t.Fatal("超过最长执行时间后上下文应结束")
	}
	assert.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)
}

func TestReceiveRejectsCancelled(t *testing.T) {
	s := NewService(nil).(*service)
	s.Cancel(-4)
	_, _, st, err := s.Receive(context.Background(), domain.ExecuteReceive{TaskId: -4, Handler: "shell"})
	require.Error(t, err)
	assert.Equal(t, domain.FAILED, st)
}
