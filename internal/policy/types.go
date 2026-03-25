package policy

type OperationType int

const (
	OpRead OperationType = iota
	OpWrite
	OpDestructive
)

func (o OperationType) String() string {
	switch o {
	case OpRead:
		return "read"
	case OpWrite:
		return "write"
	case OpDestructive:
		return "destructive"
	default:
		return "unknown"
	}
}

type SafetyMode string

const (
	SafetyModeStrict  SafetyMode = "strict"
	SafetyModeNormal  SafetyMode = "normal"
	SafetyModePermissive SafetyMode = "permissive"
)

type ContextPolicy struct {
	SafetyMode         SafetyMode `json:"safety_mode"`
	AllowWrite         bool       `json:"allow_write"`
	AllowDestructive   bool       `json:"allow_destructive"`
	DenyToolPatterns   []string   `json:"deny_tool_patterns,omitempty"`
	AllowToolPatterns  []string   `json:"allow_tool_patterns,omitempty"`
	DenySubjectPatterns []string  `json:"deny_subject_patterns,omitempty"`
	MaxReplayMessages  int64      `json:"max_replay_messages,omitempty"`
	MaxBenchmarkRate   int        `json:"max_benchmark_rate,omitempty"`
	RequireApproval    bool       `json:"require_approval"`
}
