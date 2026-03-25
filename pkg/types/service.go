package types

import "time"

type ServiceInfo struct {
	Name        string            `json:"name"`
	ID          string            `json:"id"`
	Version     string            `json:"version"`
	Description string            `json:"description,omitempty"`
	Metadata    map[string]string `json:"metadata,omitempty"`
	Endpoints   []EndpointInfo    `json:"endpoints,omitempty"`
}

type EndpointInfo struct {
	Name     string            `json:"name"`
	Subject  string            `json:"subject"`
	QueueGroup string          `json:"queue_group,omitempty"`
	Metadata map[string]string `json:"metadata,omitempty"`
}

type ServiceStats struct {
	Name        string          `json:"name"`
	ID          string          `json:"id"`
	Version     string          `json:"version"`
	Started     time.Time       `json:"started"`
	Endpoints   []EndpointStats `json:"endpoints"`
	Metadata    map[string]string `json:"metadata,omitempty"`
}

type EndpointStats struct {
	Name                string        `json:"name"`
	Subject             string        `json:"subject"`
	QueueGroup          string        `json:"queue_group,omitempty"`
	NumRequests         int           `json:"num_requests"`
	NumErrors           int           `json:"num_errors"`
	LastError           string        `json:"last_error,omitempty"`
	ProcessingTime      time.Duration `json:"processing_time"`
	AverageProcessingTime time.Duration `json:"average_processing_time"`
}

type ServicePingResult struct {
	Name    string `json:"name"`
	ID      string `json:"id"`
	Version string `json:"version"`
	RTT     int64  `json:"rtt_ns"`
}
