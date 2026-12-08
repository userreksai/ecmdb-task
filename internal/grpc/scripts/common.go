package scripts

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gotomicro/ego/core/elog"
	"github.com/userreksai/ecmdb-task/sdk/executor"
)

const (
	// terminateGracePeriod 终止信号（SIGTERM）发出后等待脚本自行退出的时间，超时后强制结束进程组
	terminateGracePeriod = 10 * time.Second
	// maxLogLineBytes 单行日志最大保留长度，超出部分截断（仍会继续读取，避免管道写满导致脚本挂起）
	maxLogLineBytes = 64 * 1024
	// maxResultChunkBytes 单个结果碎片的最大长度，超出视为非法数据丢弃
	maxResultChunkBytes = 4 * 1024 * 1024
	// defaultArchiveRetentionDays 执行现场归档的默认保留天数
	defaultArchiveRetentionDays = 7
	// archiveCleanupInterval 归档清理的最小间隔
	archiveCleanupInterval = time.Hour
	// maskedValue 归档、命令行参数中敏感变量的替代值
	maskedValue = "[MASKED]"
)

// getTempDir 获取临时目录，默认为 /app
func getTempDir() string {
	if dir := os.Getenv("SCRIPT_TEMP_DIR"); dir != "" {
		return dir
	}
	return "/app"
}

// archiveRetention 执行现场归档保留时长，环境变量 SCRIPT_ARCHIVE_RETENTION_DAYS 可调整，<=0 表示不归档
func archiveRetention() time.Duration {
	days := defaultArchiveRetentionDays
	if raw := strings.TrimSpace(os.Getenv("SCRIPT_ARCHIVE_RETENTION_DAYS")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil {
			days = n
		}
	}
	return time.Duration(days) * 24 * time.Hour
}

// ---------------------------
// 通用抽象定义
// ---------------------------

// GetDefaultHandlers 获取系统内置的默认处理器列表
func GetDefaultHandlers() []executor.TaskHandler {
	return []executor.TaskHandler{
		NewShellTaskHandler(),
		NewPythonTaskHandler(),
	}
}

// CmdBuilder 构建命令行的函数签名；ctx 取消（终止 / 超时）时命令会被结束
type CmdBuilder func(ctx context.Context, codeFile string, args string, varsResource string) (*exec.Cmd, error)

// VarsProcessor 处理变量的函数签名。
// 返回值 resource 交给 CmdBuilder（Shell 为变量文件路径，Python 为脱敏后的 JSON）；
// tempFile 非空时表示处理过程中写入的临时文件，执行结束后会被删除（其中可能含有敏感值，不归档）。
type VarsProcessor func(varsJSON string) (resource string, tempFile string, err error)

// ScriptExecutor 通用脚本执行器
type ScriptExecutor struct {
	language      string
	filePattern   string
	cmdBuilder    CmdBuilder
	varsProcessor VarsProcessor
}

func NewScriptExecutor(
	language string,
	filePattern string,
	cmdBuilder CmdBuilder,
	varsProcessor VarsProcessor,
) *ScriptExecutor {
	return &ScriptExecutor{
		language:      language,
		filePattern:   filePattern,
		cmdBuilder:    cmdBuilder,
		varsProcessor: varsProcessor,
	}
}

func (e *ScriptExecutor) Run(ctx *executor.Context) error {
	logger := ctx.Logger()

	// 1. 获取参数 (支持动态解析)
	code, err := ctx.GetResolvedParam("code")
	if err != nil {
		return fmt.Errorf("resolve code param failed: %w", err)
	}
	args, err := ctx.GetResolvedParam("args")
	if err != nil {
		return fmt.Errorf("resolve args param failed: %w", err)
	}
	vars, err := ctx.GetResolvedParam("variables")
	if err != nil {
		return fmt.Errorf("resolve variables param failed: %w", err)
	}
	if code == "" {
		return fmt.Errorf("[%s] code parameter is required", e.language)
	}

	// 2. 准备执行环境
	codeFile, err := createTempFile(e.filePattern, []byte(code), 0o700)
	if err != nil {
		return fmt.Errorf("create code file failed: %w", err)
	}
	varsResource, varsTempFile, err := e.varsProcessor(vars)
	if err != nil {
		_ = os.Remove(codeFile)
		return fmt.Errorf("process vars failed: %w", err)
	}
	// 变量临时文件可能含有敏感值：执行结束立即删除，不进入归档
	defer func() {
		if varsTempFile != "" {
			_ = os.Remove(varsTempFile)
		}
	}()

	runCtx := ctx.Context()
	cmd, err := e.cmdBuilder(runCtx, codeFile, args, varsResource)
	if err != nil {
		_ = os.Remove(codeFile)
		return fmt.Errorf("create cmd failed: %w", err)
	}
	defer e.archive(ctx.TaskID, codeFile, args, vars)

	// 3. 终止与超时：ctx 被取消时先向整个进程组发 SIGTERM，宽限期后由 WaitDelay 强制结束，
	//    同时保证子进程占用输出管道时 Wait 也能返回
	setProcessGroup(cmd)
	cmd.Cancel = func() error { return terminateProcessTree(cmd) }
	cmd.WaitDelay = terminateGracePeriod

	// 4. 执行命令
	logger.Info("开始执行脚本", elog.String("language", e.language))

	// 结果通道（专用 Pipe，物理隔离日志）
	resultReader, resultWriter, err := os.Pipe()
	if err != nil {
		return fmt.Errorf("create result pipe failed: %w", err)
	}
	defer resultReader.Close()

	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		resultWriter.Close()
		return fmt.Errorf("get stdout pipe failed: %w", err)
	}
	stderrPipe, err := cmd.StderrPipe()
	if err != nil {
		resultWriter.Close()
		return fmt.Errorf("get stderr pipe failed: %w", err)
	}

	// 告知脚本结果上报 FD 为 3（ExtraFiles 的索引偏移）；完整变量 JSON（含敏感值）通过环境变量提供，
	// 不放在命令行参数里，避免同机其他用户通过 ps 看到密码
	cmd.ExtraFiles = []*os.File{resultWriter}
	cmd.Env = append(os.Environ(),
		"FORCE_COLOR=1",
		"TERM=xterm-256color",
		"PYTHONUNBUFFERED=1",
		"EWORK_RESULT_FD=3",
		"EWORK_VARIABLES="+vars,
	)

	if err = cmd.Start(); err != nil {
		resultWriter.Close()
		return fmt.Errorf("start cmd failed: %w", err)
	}
	// 必须在 Start 后关闭父进程中的写口，否则 resultReader 永远不会结束读取
	resultWriter.Close()

	var wg sync.WaitGroup
	wg.Add(3)
	go streamOutput(ctx, stdoutPipe, &wg)
	go streamOutput(ctx, stderrPipe, &wg)
	go func() {
		defer wg.Done()
		streamResult(ctx, resultReader)
	}()

	err = cmd.Wait()
	// 脚本被终止时，清理可能残留的子进程（进程组）
	if runCtx.Err() != nil {
		_ = killProcessTree(cmd)
	}
	// 结果管道可能被残留子进程持有：主进程结束后关闭读端，保证结果协程退出
	_ = resultReader.Close()
	wg.Wait()

	if runCtx.Err() != nil {
		reason := "已被终止"
		if errors.Is(runCtx.Err(), context.DeadlineExceeded) {
			reason = "执行超时"
		}
		logger.Warn("脚本被结束", elog.String("reason", reason))
		ctx.Log("[ecmdb-task] 脚本%s，进程已结束", reason)
		return fmt.Errorf("脚本%s: %w", reason, runCtx.Err())
	}
	if err != nil {
		logger.Error("脚本执行进程返回非零状态码", elog.FieldErr(err))
		return fmt.Errorf("脚本执行失败 (退出码非0): %w", err)
	}
	return nil
}

// streamOutput 逐行转发脚本输出到执行日志。
// 单行超过 maxLogLineBytes 时截断保留，但会继续读完该行：如果停止读取，管道写满后脚本会永久阻塞。
func streamOutput(ctx *executor.Context, reader io.Reader, wg *sync.WaitGroup) {
	defer wg.Done()
	readLines(reader, maxLogLineBytes, func(line []byte, truncated bool) {
		text := string(line)
		if truncated {
			text += " ...(该行过长，已截断)"
		}
		ctx.Log("%s", text)
	})
}

// readLines 按行读取，不限制行长度；回调收到的行最多 limit 字节
func readLines(reader io.Reader, limit int, fn func(line []byte, truncated bool)) {
	br := bufio.NewReaderSize(reader, 32*1024)
	var buf []byte
	truncated := false
	for {
		chunk, err := br.ReadSlice('\n')
		if len(chunk) > 0 {
			if room := limit - len(buf); room > 0 {
				if len(chunk) > room {
					buf = append(buf, chunk[:room]...)
					truncated = true
				} else {
					buf = append(buf, chunk...)
				}
			} else {
				truncated = true
			}
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if len(buf) > 0 || err == nil {
			fn(bytes.TrimRight(buf, "\r\n"), truncated)
		}
		buf, truncated = buf[:0], false
		if err != nil {
			return
		}
	}
}

// streamResult 读取 FD 3 上报的结果并合并。
//
// 约定：脚本每次写入一个 JSON 对象（单行 NDJSON 或多行格式化 JSON 均可），多次写入按键合并。
// 遇到无法解析的内容时记录到执行日志并丢弃这一段，继续读取后续结果——
// 不能像 json.Decoder 那样在错误处原地重试，否则会无限循环，执行永远无法结束。
func streamResult(ctx *executor.Context, reader io.Reader) {
	var pending []byte
	flush := func(force bool) {
		trimmed := bytes.TrimSpace(pending)
		if len(trimmed) == 0 {
			pending = pending[:0]
			return
		}
		var partial map[string]any
		err := json.Unmarshal(trimmed, &partial)
		switch {
		case err == nil && partial != nil:
			ctx.AddResult(partial)
		case err == nil:
			ctx.Log("[ecmdb-task] 结果通道收到非 JSON 对象，已忽略: %s", preview(trimmed))
		case !force && isIncompleteJSON(err) && len(pending) < maxResultChunkBytes:
			// 多行 JSON 尚未写完，继续累积
			return
		default:
			ctx.Log("[ecmdb-task] 结果通道收到无法解析的内容，已忽略（应为 JSON 对象）: %s", preview(trimmed))
		}
		pending = pending[:0]
	}

	readLines(reader, maxResultChunkBytes, func(line []byte, truncated bool) {
		if truncated {
			ctx.Log("[ecmdb-task] 结果通道单行超过 %d 字节，已忽略", maxResultChunkBytes)
			pending = pending[:0]
			return
		}
		pending = append(pending, line...)
		pending = append(pending, '\n')
		flush(false)
	})
	flush(true)
}

// isIncompleteJSON 判断解析错误是否只是"内容还没写完"（多行格式化 JSON 的中间状态）
func isIncompleteJSON(err error) bool {
	return errors.Is(err, io.ErrUnexpectedEOF) || strings.Contains(err.Error(), "unexpected end of JSON input")
}

func preview(b []byte) string {
	const max = 200
	if len(b) > max {
		return string(b[:max]) + "..."
	}
	return string(b)
}

// sanitizeVariables 把变量 JSON 中敏感变量的值替换为 replacement（用于归档、命令行参数）
func sanitizeVariables(varsJSON, replacement string) string {
	if strings.TrimSpace(varsJSON) == "" {
		return varsJSON
	}
	var vars []executor.Variable
	if err := json.Unmarshal([]byte(varsJSON), &vars); err != nil {
		return ""
	}
	for i := range vars {
		if vars[i].Secret {
			vars[i].Value = replacement
		}
	}
	out, err := json.Marshal(vars)
	if err != nil {
		return ""
	}
	return string(out)
}

// archive 归档执行现场（代码、参数、脱敏后的变量），并按保留期清理旧归档
func (e *ScriptExecutor) archive(taskID int64, codeFile string, args string, rawVars string) {
	retention := archiveRetention()
	if retention <= 0 {
		_ = os.Remove(codeFile)
		return
	}
	defer cleanupArchives(retention)

	currentTime := time.Now().Format("20060102150405")
	archiveDir := filepath.Join(getTempDir(), fmt.Sprintf("%d_%s", taskID, currentTime))
	if err := os.MkdirAll(archiveDir, 0o700); err != nil {
		fmt.Printf("create archive dir failed: %v\n", err)
		_ = os.Remove(codeFile)
		return
	}

	moveFile(codeFile, archiveDir)
	if args != "" {
		saveFile(filepath.Join(archiveDir, "scripts.args"), []byte(args))
	}
	if rawVars != "" {
		saveFile(filepath.Join(archiveDir, "scripts.vars.json"), []byte(sanitizeVariables(rawVars, maskedValue)))
	}
}

var lastArchiveCleanup atomic.Int64

// cleanupArchives 删除超过保留期的执行现场归档目录（目录名形如 <任务ID>_<时间>），每小时最多执行一次
func cleanupArchives(retention time.Duration) {
	now := time.Now()
	last := lastArchiveCleanup.Load()
	if now.Sub(time.Unix(0, last)) < archiveCleanupInterval || !lastArchiveCleanup.CompareAndSwap(last, now.UnixNano()) {
		return
	}
	entries, err := os.ReadDir(getTempDir())
	if err != nil {
		return
	}
	for _, entry := range entries {
		if !entry.IsDir() || !isArchiveDirName(entry.Name()) {
			continue
		}
		info, infoErr := entry.Info()
		if infoErr != nil || now.Sub(info.ModTime()) < retention {
			continue
		}
		_ = os.RemoveAll(filepath.Join(getTempDir(), entry.Name()))
	}
}

func isArchiveDirName(name string) bool {
	id, ts, ok := strings.Cut(name, "_")
	if !ok || len(ts) != len("20060102150405") {
		return false
	}
	if _, err := strconv.ParseInt(id, 10, 64); err != nil {
		return false
	}
	_, err := time.Parse("20060102150405", ts)
	return err == nil
}

// ---------------------------
// 基础 Helper 函数
// ---------------------------
func createTempFile(pattern string, content []byte, perm os.FileMode) (string, error) {
	f, err := os.CreateTemp(getTempDir(), pattern)
	if err != nil {
		return "", err
	}
	defer f.Close()

	if err = f.Chmod(perm); err != nil {
		_ = os.Remove(f.Name())
		return "", err
	}
	if _, err = f.Write(content); err != nil {
		_ = os.Remove(f.Name())
		return "", err
	}
	return f.Name(), nil
}

func moveFile(src, destDir string) {
	if src == "" {
		return
	}
	if _, err := os.Stat(src); os.IsNotExist(err) {
		return
	}

	base := filepath.Base(src)
	dest := filepath.Join(destDir, "scripts"+filepath.Ext(base))

	if err := os.Rename(src, dest); err != nil {
		fmt.Printf("move file %s failed: %v\n", src, err)
	}
}

func saveFile(path string, content []byte) {
	if err := os.WriteFile(path, content, 0o600); err != nil {
		fmt.Printf("save file %s failed: %v\n", path, err)
	}
}
