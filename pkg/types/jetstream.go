package types

import "time"

type StreamSummary struct {
	Name        string            `json:"name"`
	Subjects    []string          `json:"subjects"`
	Retention   string            `json:"retention"`
	Storage     string            `json:"storage"`
	Replicas    int               `json:"replicas"`
	Messages    uint64            `json:"messages"`
	Bytes       uint64            `json:"bytes"`
	FirstSeq    uint64            `json:"first_seq"`
	LastSeq     uint64            `json:"last_seq"`
	ConsumerCnt int               `json:"consumer_count"`
	Created     time.Time         `json:"created"`
	Config      *StreamConfig     `json:"config,omitempty"`
	State       *StreamState      `json:"state,omitempty"`
	Cluster     *ClusterInfo      `json:"cluster,omitempty"`
	Mirror      *StreamSourceInfo `json:"mirror,omitempty"`
	Sources     []StreamSourceInfo `json:"sources,omitempty"`
}

type StreamConfig struct {
	Name                 string        `json:"name"`
	Description          string        `json:"description,omitempty"`
	Subjects             []string      `json:"subjects"`
	Retention            string        `json:"retention"`
	MaxConsumers         int           `json:"max_consumers"`
	MaxMsgs              int64         `json:"max_msgs"`
	MaxBytes             int64         `json:"max_bytes"`
	MaxAge               time.Duration `json:"max_age"`
	MaxMsgsPerSubject    int64         `json:"max_msgs_per_subject"`
	MaxMsgSize           int32         `json:"max_msg_size"`
	Discard              string        `json:"discard"`
	Storage              string        `json:"storage"`
	Replicas             int           `json:"replicas"`
	NoAck                bool          `json:"no_ack"`
	DuplicateWindow      time.Duration `json:"duplicate_window"`
	Sealed               bool          `json:"sealed"`
	DenyDelete           bool          `json:"deny_delete"`
	DenyPurge            bool          `json:"deny_purge"`
	AllowRollupHeaders   bool          `json:"allow_rollup_headers"`
	AllowDirect          bool          `json:"allow_direct"`
	MirrorDirect         bool          `json:"mirror_direct"`
	DiscardNewPerSubject bool          `json:"discard_new_per_subject"`
}

type StreamState struct {
	Messages   uint64    `json:"messages"`
	Bytes      uint64    `json:"bytes"`
	FirstSeq   uint64    `json:"first_seq"`
	FirstTime  time.Time `json:"first_time"`
	LastSeq    uint64    `json:"last_seq"`
	LastTime   time.Time `json:"last_time"`
	Consumers  int       `json:"consumers"`
	NumDeleted int       `json:"num_deleted"`
	NumSubjects uint64   `json:"num_subjects"`
}

type ClusterInfo struct {
	Name     string        `json:"name,omitempty"`
	Leader   string        `json:"leader,omitempty"`
	Replicas []PeerInfo    `json:"replicas,omitempty"`
}

type PeerInfo struct {
	Name    string        `json:"name"`
	Current bool          `json:"current"`
	Active  time.Duration `json:"active"`
	Offline bool          `json:"offline"`
	Lag     uint64        `json:"lag"`
}

type StreamSourceInfo struct {
	Name   string `json:"name"`
	Lag    uint64 `json:"lag"`
	Active int64  `json:"active"`
}

type ConsumerSummary struct {
	StreamName     string         `json:"stream_name"`
	Name           string         `json:"name"`
	Created        time.Time      `json:"created"`
	Config         *ConsumerConfig `json:"config,omitempty"`
	Delivered      SequenceInfo   `json:"delivered"`
	AckFloor       SequenceInfo   `json:"ack_floor"`
	NumAckPending  int            `json:"num_ack_pending"`
	NumRedelivered int            `json:"num_redelivered"`
	NumWaiting     int            `json:"num_waiting"`
	NumPending     uint64         `json:"num_pending"`
	Cluster        *ClusterInfo   `json:"cluster,omitempty"`
	PushBound      bool           `json:"push_bound"`
	Paused         bool           `json:"paused"`
	PauseRemaining time.Duration  `json:"pause_remaining,omitempty"`
}

type ConsumerConfig struct {
	Name              string        `json:"name,omitempty"`
	Durable           string        `json:"durable_name,omitempty"`
	Description       string        `json:"description,omitempty"`
	DeliverPolicy     string        `json:"deliver_policy"`
	AckPolicy         string        `json:"ack_policy"`
	AckWait           time.Duration `json:"ack_wait"`
	MaxDeliver        int           `json:"max_deliver"`
	FilterSubject     string        `json:"filter_subject,omitempty"`
	FilterSubjects    []string      `json:"filter_subjects,omitempty"`
	ReplayPolicy      string        `json:"replay_policy"`
	MaxAckPending     int           `json:"max_ack_pending"`
	MaxWaiting        int           `json:"max_waiting"`
	InactiveThreshold time.Duration `json:"inactive_threshold"`
}

type SequenceInfo struct {
	Consumer uint64 `json:"consumer_seq"`
	Stream   uint64 `json:"stream_seq"`
}

type ConsumerLagReport struct {
	StreamName     string `json:"stream_name"`
	ConsumerName   string `json:"consumer_name"`
	NumPending     uint64 `json:"num_pending"`
	NumAckPending  int    `json:"num_ack_pending"`
	NumRedelivered int    `json:"num_redelivered"`
	LastDelivered  uint64 `json:"last_delivered_stream_seq"`
	LastAcked      uint64 `json:"last_acked_stream_seq"`
	StreamMessages uint64 `json:"stream_messages"`
	LagPercent     float64 `json:"lag_percent"`
}
