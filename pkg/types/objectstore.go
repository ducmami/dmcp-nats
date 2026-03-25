package types

import "time"

type ObjectBucketSummary struct {
	Bucket      string    `json:"bucket"`
	Description string    `json:"description,omitempty"`
	TTL         int64     `json:"ttl_ns,omitempty"`
	Storage     string    `json:"storage"`
	Replicas    int       `json:"replicas"`
	Sealed      bool      `json:"sealed"`
	Size        uint64    `json:"size"`
	Objects     uint64    `json:"objects"`
	StreamName  string    `json:"stream_name"`
	MaxChunkSize int32    `json:"max_chunk_size,omitempty"`
	MaxBytes    int64     `json:"max_bytes,omitempty"`
}

type ObjectMeta struct {
	Bucket      string    `json:"bucket"`
	Name        string    `json:"name"`
	Description string    `json:"description,omitempty"`
	Size        uint64    `json:"size"`
	Chunks      uint32    `json:"chunks"`
	Digest      string    `json:"digest,omitempty"`
	ModTime     time.Time `json:"mod_time"`
	Deleted     bool      `json:"deleted"`
	Headers     map[string][]string `json:"headers,omitempty"`
}
