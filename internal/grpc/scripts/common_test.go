package scripts

import (
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gotomicro/ego/core/elog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/userreksai/ecmdb-task/sdk/executor"
)

type memLogger struct {
	mu    sync.Mutex
	lines []string
}

func (l *memLogger) Log(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, strings.TrimSpace(strings.ReplaceAll(sprintf(format, args...), "\n", " ")))
}
func (l *memLogger) Close() {}

func sprintf(format string, args ...any) string {
	if len(args) == 0 {
		return format
	}
	return strings.TrimSpace(fmtSprintf(format, args...))
}

func newTestContext(params map[string]string) (*executor.Context, *memLogger) {
	logs := &memLogger{}
	return executor.NewContextWithLogger(t0Ctx(), 1, 1, "t", "shell", params, elog.DefaultLogger, logs), logs
}

func TestStreamResult(t *testing.T) {
	testCases := []struct {
		name       string
		input      string
		wantResult string
		wantLogged string
	}{
		{name: "单行 NDJSON 多次写入按键合并", input: "{\"a\":1}\n{\"b\":\"x\"}\n", wantResult: `{"a":1,"b":"x"}`},
		{name: "多行格式化 JSON", input: "{\n  \"version\": \"1.2.3\",\n  \"ok\": true\n}\n", wantResult: `{"ok":true,"version":"1.2.3"}`},
		{name: "非 JSON 行被忽略且不会卡死", input: "ok\n{\"a\":1}\n", wantResult: `{"a":1}`, wantLogged: "无法解析"},
		{name: "JSON 数组被忽略", input: "[1,2]\n{\"a\":1}\n", wantResult: `{"a":1}`, wantLogged: "无法解析"},
		{name: "未写完的 JSON 在结束时报错", input: "{\"a\":", wantResult: "", wantLogged: "无法解析"},
		{name: "空输入", input: "", wantResult: ""},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, logs := newTestContext(nil)
			done := make(chan struct{})
			go func() {
				streamResult(ctx, strings.NewReader(tc.input))
				close(done)
			}()
			select {
			case <-done:
			case <-time.After(3 * time.Second):
				t.Fatal("结果读取没有结束（死循环）")
			}
			if tc.wantResult == "" {
				assert.Empty(t, ctx.GetResultJson())
			} else {
				assert.JSONEq(t, tc.wantResult, ctx.GetResultJson())
			}
			if tc.wantLogged != "" {
				assert.Contains(t, strings.Join(logs.lines, "\n"), tc.wantLogged)
			}
		})
	}
}

func TestReadLinesLongLine(t *testing.T) {
	long := strings.Repeat("x", 200*1024)
	var got []string
	var truncated []bool
	readLines(strings.NewReader(long+"\nnext\n"), 1024, func(line []byte, tr bool) {
		got = append(got, string(line))
		truncated = append(truncated, tr)
	})
	require.Len(t, got, 2, "超长行之后的内容必须继续被读取")
	assert.Len(t, got[0], 1024)
	assert.True(t, truncated[0])
	assert.Equal(t, "next", got[1])
	assert.False(t, truncated[1])
}

func TestShellQuoteAndVars(t *testing.T) {
	assert.Equal(t, `'a b'`, shellQuote("a b"))
	assert.Equal(t, `'it'\''s $(rm -rf /)'`, shellQuote("it's $(rm -rf /)"))

	_, _, err := prepareShellVars(`[{"key":"bad-name","value":"x"}]`)
	require.Error(t, err)
}

func TestSanitizeVariables(t *testing.T) {
	raw := `[{"key":"PASS","value":"p","secret":true},{"key":"ENV","value":"prod","secret":false}]`
	out := sanitizeVariables(raw, maskedValue)
	assert.NotContains(t, out, `"p"`)
	assert.Contains(t, out, maskedValue)
	assert.Contains(t, out, `"prod"`)
}

func TestIsArchiveDirName(t *testing.T) {
	assert.True(t, isArchiveDirName("123_20261208101010"))
	assert.False(t, isArchiveDirName("scripts-1.sh"))
	assert.False(t, isArchiveDirName("abc_20261208101010"))
}
