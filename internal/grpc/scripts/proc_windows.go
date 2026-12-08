//go:build windows

package scripts

import (
	"errors"
	"os"
	"os/exec"
)

// Windows 没有进程组信号，这里只结束脚本主进程（执行器正式运行环境为 Linux）。

func setProcessGroup(*exec.Cmd) {}

func terminateProcessTree(cmd *exec.Cmd) error { return killProcessTree(cmd) }

func killProcessTree(cmd *exec.Cmd) error {
	if cmd.Process == nil {
		return nil
	}
	err := cmd.Process.Kill()
	if errors.Is(err, os.ErrProcessDone) {
		return nil
	}
	return err
}
