package types

import "time"

type ServerInfo struct {
	Name       string    `json:"name"`
	ID         string    `json:"id"`
	Version    string    `json:"version"`
	Host       string    `json:"host"`
	Port       int       `json:"port"`
	Cluster    string    `json:"cluster,omitempty"`
	Domain     string    `json:"domain,omitempty"`
	Tags       []string  `json:"tags,omitempty"`
	JetStream  bool      `json:"jetstream"`
	MaxPayload int64     `json:"max_payload"`
	Start      time.Time `json:"start"`
	Uptime     string    `json:"uptime"`
	Mem        int64     `json:"mem"`
	Cores      int       `json:"cores"`
	CPU        float64   `json:"cpu"`
	Connections int      `json:"connections"`
	TotalConnections int64 `json:"total_connections"`
	Routes     int       `json:"routes"`
	Remotes    int       `json:"remotes"`
	Leafnodes  int       `json:"leafnodes"`
	SlowConsumers int64  `json:"slow_consumers"`
	InMsgs     int64     `json:"in_msgs"`
	OutMsgs    int64     `json:"out_msgs"`
	InBytes    int64     `json:"in_bytes"`
	OutBytes   int64     `json:"out_bytes"`
}

type HealthReport struct {
	Status      string       `json:"status"`
	Timestamp   time.Time    `json:"timestamp"`
	Servers     []ServerInfo `json:"servers,omitempty"`
	JetStream   *JetStreamHealthReport `json:"jetstream,omitempty"`
}

type JetStreamHealthReport struct {
	Enabled       bool   `json:"enabled"`
	Streams       int    `json:"streams"`
	Consumers     int    `json:"consumers"`
	Messages      uint64 `json:"messages"`
	Bytes         uint64 `json:"bytes"`
	MemoryUsed    uint64 `json:"memory_used"`
	StorageUsed   uint64 `json:"storage_used"`
	MemoryMax     int64  `json:"memory_max"`
	StorageMax    int64  `json:"storage_max"`
	AccountCount  int    `json:"account_count"`
	HAAssets      int    `json:"ha_assets"`
	APITotal      uint64 `json:"api_total"`
	APIErrors     uint64 `json:"api_errors"`
}

type StreamHealthReport struct {
	Name            string `json:"name"`
	Messages        uint64 `json:"messages"`
	Bytes           uint64 `json:"bytes"`
	ConsumerCount   int    `json:"consumer_count"`
	ReplicaCount    int    `json:"replica_count"`
	AllReplicasOK   bool   `json:"all_replicas_ok"`
	HasLeader       bool   `json:"has_leader"`
	LagTotal        uint64 `json:"lag_total"`
}

type ConsumerHealthReport struct {
	StreamName     string  `json:"stream_name"`
	ConsumerName   string  `json:"consumer_name"`
	NumPending     uint64  `json:"num_pending"`
	NumAckPending  int     `json:"num_ack_pending"`
	NumRedelivered int     `json:"num_redelivered"`
	LagPercent     float64 `json:"lag_percent"`
	Healthy        bool    `json:"healthy"`
	Issues         []string `json:"issues,omitempty"`
}

type AccountInfo struct {
	Memory         int64  `json:"memory"`
	Storage        int64  `json:"storage"`
	Streams        int    `json:"streams"`
	Consumers      int    `json:"consumers"`
	Domain         string `json:"domain,omitempty"`
	API            APIStats `json:"api"`
	MemoryMaxStream int64 `json:"memory_max_stream,omitempty"`
	StorageMaxStream int64 `json:"storage_max_stream,omitempty"`
	MaxAckPending  int    `json:"max_ack_pending,omitempty"`
	Limits         AccountLimits `json:"limits"`
}

type APIStats struct {
	Total  uint64 `json:"total"`
	Errors uint64 `json:"errors"`
}

type AccountLimits struct {
	MaxMemory    int64 `json:"max_memory"`
	MaxStorage   int64 `json:"max_storage"`
	MaxStreams   int   `json:"max_streams"`
	MaxConsumers int   `json:"max_consumers"`
	MaxAckPending int  `json:"max_ack_pending"`
	MemoryMaxStreamBytes int64 `json:"memory_max_stream_bytes"`
	StorageMaxStreamBytes int64 `json:"storage_max_stream_bytes"`
	MaxBytesRequired bool `json:"max_bytes_required"`
}
