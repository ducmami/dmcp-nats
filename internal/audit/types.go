package audit

import "time"

type Event struct {
	Timestamp     time.Time `json:"timestamp"`
	Actor         string    `json:"actor"`
	Context       string    `json:"context"`
	Tool          string    `json:"tool"`
	Target        string    `json:"target,omitempty"`
	ArgsHash      string    `json:"args_hash,omitempty"`
	Result        string    `json:"result"`
	DurationMs    int64     `json:"duration_ms"`
	Approval      string    `json:"approval,omitempty"`
	CorrelationID string    `json:"correlation_id"`
	ErrorCode     string    `json:"error_code,omitempty"`
	ErrorMessage  string    `json:"error_message,omitempty"`
}

const (
	ResultSuccess = "success"
	ResultDenied  = "denied"
	ResultFailed  = "failed"

	ApprovalRequired    = "required"
	ApprovalGranted     = "granted"
	ApprovalNotRequired = "not-required"

	ActorUser   = "user"
	ActorAgent  = "agent"
	ActorSystem = "system"
)
