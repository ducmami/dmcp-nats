package types

import "time"

type KVBucketSummary struct {
	Bucket      string    `json:"bucket"`
	Description string    `json:"description,omitempty"`
	Created     time.Time `json:"created"`
	Values      uint64    `json:"values"`
	Bytes       uint64    `json:"bytes"`
	History     int64     `json:"history"`
	TTL         int64     `json:"ttl_ns,omitempty"`
	MaxValueSize int32    `json:"max_value_size"`
	MaxBytes    int64     `json:"max_bytes"`
	Replicas    int       `json:"replicas"`
	Storage     string    `json:"storage"`
	StreamName  string    `json:"stream_name"`
	IsCompressed bool    `json:"is_compressed"`
}

type KVEntry struct {
	Bucket    string    `json:"bucket"`
	Key       string    `json:"key"`
	Value     string    `json:"value"`
	Revision  uint64    `json:"revision"`
	Created   time.Time `json:"created"`
	Operation string    `json:"operation"`
	Delta     uint64    `json:"delta,omitempty"`
}
