//go:build !windows

package scripts

import (
	"errors"
	"os/exec"
	"syscall"
)

// setProcessGroup 让脚本进程成为新进程组的组长，终止时可以连同它派生的子进程一起结束
func setProcessGroup(cmd *exec.Cmd) {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.Setpgid = true
}

// terminateProcessTree 向整个进程组发送 SIGTERM，给脚本清理现场的机会
func terminateProcessTree(cmd *exec.Cmd) error {
	return signalGroup(cmd, syscall.SIGTERM)
}

// killProcessTree 强制结束整个进程组（宽限期过后仍未退出时使用）
func killProcessTree(cmd *exec.Cmd) error {
	return signalGroup(cmd, syscall.SIGKILL)
}

func signalGroup(cmd *exec.Cmd, sig syscall.Signal) error {
	if cmd.Process == nil {
		return nil
	}
	err := syscall.Kill(-cmd.Process.Pid, sig)
	if errors.Is(err, syscall.ESRCH) {
		return nil
	}
	return err
}
