//go:build !windows

package scripts

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/gotomicro/ego/core/elog"
	"github.com/stretchr/testify/require"
	"github.com/userreksai/ecmdb-task/sdk/executor"
)

// TestRunTerminatesProcessTree 取消上下文后，脚本及其子进程必须在宽限期内结束
func TestRunTerminatesProcessTree(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("SCRIPT_TEMP_DIR", dir)
	t.Setenv("SCRIPT_ARCHIVE_RETENTION_DAYS", "0")

	ctx, cancel := context.WithCancel(context.Background())
	params := map[string]string{"code": "sleep 300 &\nsleep 300\n", "args": "{}", "variables": "[]"}
	taskCtx := executor.NewContextWithLogger(ctx, 1, 1, "t", "shell", params, elog.DefaultLogger, &memLogger{})

	done := make(chan error, 1)
	go func() { done <- NewShellTaskHandler().Run(taskCtx) }()
	time.Sleep(500 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		require.Error(t, err)
	case <-time.After(terminateGracePeriod + 5*time.Second):
		t.Fatal("取消后脚本没有结束")
	}
	_ = os.RemoveAll(dir)
}
