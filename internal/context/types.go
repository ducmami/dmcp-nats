package context

import "time"

type NatsContext struct {
	Name        string    `json:"name"`
	Description string    `json:"description,omitempty"`
	URL         string    `json:"url"`
	User        string    `json:"user,omitempty"`
	Password    string    `json:"password,omitempty"`
	Token       string    `json:"token,omitempty"`
	Creds       string    `json:"creds,omitempty"`
	NKey        string    `json:"nkey,omitempty"`
	Cert        string    `json:"cert,omitempty"`
	Key         string    `json:"key,omitempty"`
	CA          string    `json:"ca,omitempty"`
	JSDomain    string    `json:"jetstream_domain,omitempty"`
	JSAPIPrefix string    `json:"jetstream_api_prefix,omitempty"`
	InboxPrefix string    `json:"inbox_prefix,omitempty"`
	Environment string    `json:"environment,omitempty"`
	SafetyMode  string    `json:"safety_mode,omitempty"`
	CreatedAt   time.Time `json:"created_at,omitempty"`
	UpdatedAt   time.Time `json:"updated_at,omitempty"`
}

type ContextValidation struct {
	Name        string `json:"name"`
	Valid       bool   `json:"valid"`
	Connected   bool   `json:"connected"`
	JetStream   bool   `json:"jetstream"`
	ServerName  string `json:"server_name,omitempty"`
	ServerVersion string `json:"server_version,omitempty"`
	ClusterName string `json:"cluster_name,omitempty"`
	Error       string `json:"error,omitempty"`
}
