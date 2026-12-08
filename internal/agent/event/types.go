package event

const ExecuteResultEventName = "result_execute_events"

type Status uint8

func (s Status) ToUint8() uint8 {
	return uint8(s)
}

const (
	// SUCCESS 成功
	SUCCESS Status = 1
	// FAILED 失败
	failed
	FAILED Status = 2
)

type ExecuteResultEvent struct {
	TaskId     int64  `json:"task_id"`
	Result     string `json:"result"`
	WantResult string `json:"want_result"`
	Status     Status `json:"status"`
}

type ExecuteReceive struct {
	TaskId    int64                  `json:"task_id"`
	Language  string                 `json:"language"`
	Handler   string                 `json:"handler"`
	Code      string                 `json:"code"`
	Args      map[string]interface{} `json:"args"`
	Variables string                 `json:"variables"`
	// MaxExecutionSeconds 最长执行时间（秒），超过后 Agent 结束脚本；0 表示不限制
	MaxExecutionSeconds int64 `json:"max_execution_seconds,omitempty"`
}

// ControlTopic Agent 控制指令 Topic：每个 Agent 实例使用独立消费组，所有实例都能收到（广播）。
const ControlTopic = "agent_control_events"

// ControlActionCancel 终止正在执行（或尚未开始）的任务。
const ControlActionCancel = "cancel"

// ControlEvent Agent 控制指令。
type ControlEvent struct {
	TaskId int64  `json:"task_id"`
	Action string `json:"action"`
}
