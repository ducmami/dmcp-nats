package benchmark

import (
	"context"
	"math"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ducmami/dmcp-nats/internal/audit"
	nctx "github.com/ducmami/dmcp-nats/internal/context"
	"github.com/ducmami/dmcp-nats/internal/connection"
	"github.com/ducmami/dmcp-nats/internal/errors"
	"github.com/ducmami/dmcp-nats/internal/policy"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/nats-io/nats.go"
)

type Domain struct {
	connMgr   *connection.Manager
	ctxMgr    *nctx.Manager
	policyEng *policy.Engine
	auditLog  *audit.Logger
}

func Register(srv *mcp.Server, connMgr *connection.Manager, ctxMgr *nctx.Manager, policyEng *policy.Engine, auditLog *audit.Logger) {
	d := &Domain{connMgr: connMgr, ctxMgr: ctxMgr, policyEng: policyEng, auditLog: auditLog}
	d.registerTools(srv)
}

type PubSubBenchInput struct {
	Context     string `json:"context,omitempty" jsonschema:"NATS context name"`
	Subject     string `json:"subject,omitempty" jsonschema:"subject for benchmark, default bench.test"`
	Messages    int    `json:"messages,omitempty" jsonschema:"number of messages, default 1000, max 100000"`
	PayloadSize int    `json:"payload_size,omitempty" jsonschema:"payload size in bytes, default 128"`
}

type ReqReplyBenchInput struct {
	Context     string `json:"context,omitempty" jsonschema:"NATS context name"`
	Subject     string `json:"subject,omitempty" jsonschema:"subject for benchmark"`
	Requests    int    `json:"requests,omitempty" jsonschema:"number of requests, default 100, max 10000"`
	PayloadSize int    `json:"payload_size,omitempty" jsonschema:"payload size in bytes, default 128"`
}

type LatencyProbeInput struct {
	Context  string `json:"context,omitempty" jsonschema:"NATS context name"`
	Samples  int    `json:"samples,omitempty" jsonschema:"number of samples, default 100"`
}

func (d *Domain) registerTools(srv *mcp.Server) {
	mcp.AddTool(srv, &mcp.Tool{
		Name:        "bench_pubsub_start",
		Description: "Run a pub/sub throughput benchmark. Policy-gated and rate-limited.",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input PubSubBenchInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "bench_pubsub_start", policy.OpWrite); err != nil {
			return nil, nil, err
		}

		nc, err := d.connMgr.GetConn(input.Context)
		if err != nil {
			return nil, nil, err
		}

		subject := input.Subject
		if subject == "" {
			subject = "bench.test"
		}
		msgs := input.Messages
		if msgs <= 0 {
			msgs = 1000
		}
		if msgs > 100000 {
			msgs = 100000
		}
		payloadSize := input.PayloadSize
		if payloadSize <= 0 {
			payloadSize = 128
		}

		payload := make([]byte, payloadSize)

		var received atomic.Int64
		sub, err := nc.Subscribe(subject, func(msg *nats.Msg) {
			received.Add(1)
		})
		if err != nil {
			return nil, nil, errors.Newf(errors.InternalError, "subscribe failed: %v", err)
		}
		defer sub.Unsubscribe()

		nc.Flush()

		pubStart := time.Now()
		for i := 0; i < msgs; i++ {
			if err := nc.Publish(subject, payload); err != nil {
				return nil, nil, errors.Newf(errors.InternalError, "publish failed at msg %d: %v", i, err)
			}
		}
		nc.Flush()
		pubDur := time.Since(pubStart)

		time.Sleep(500 * time.Millisecond)

		totalReceived := received.Load()
		throughput := float64(msgs) / pubDur.Seconds()
		mbps := float64(msgs*payloadSize) / pubDur.Seconds() / 1024 / 1024

		result := map[string]any{
			"subject":        subject,
			"messages":       msgs,
			"payload_size":   payloadSize,
			"publish_time":   pubDur.String(),
			"received":       totalReceived,
			"throughput_msg": math.Round(throughput),
			"throughput_mb":  math.Round(mbps*100) / 100,
			"duration":       time.Since(start).String(),
		}

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "bench_pubsub_start", Target: subject, Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, result, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "bench_request_reply_start",
		Description: "Run a request/reply latency benchmark. Returns p50/p95/p99 latencies.",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input ReqReplyBenchInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "bench_request_reply_start", policy.OpWrite); err != nil {
			return nil, nil, err
		}

		nc, err := d.connMgr.GetConn(input.Context)
		if err != nil {
			return nil, nil, err
		}

		subject := input.Subject
		if subject == "" {
			subject = "bench.reqreply"
		}
		requests := input.Requests
		if requests <= 0 {
			requests = 100
		}
		if requests > 10000 {
			requests = 10000
		}
		payloadSize := input.PayloadSize
		if payloadSize <= 0 {
			payloadSize = 128
		}

		sub, err := nc.Subscribe(subject, func(msg *nats.Msg) {
			msg.Respond(msg.Data)
		})
		if err != nil {
			return nil, nil, errors.Newf(errors.InternalError, "subscribe failed: %v", err)
		}
		defer sub.Unsubscribe()
		nc.Flush()

		payload := make([]byte, payloadSize)
		latencies := make([]time.Duration, 0, requests)
		var mu sync.Mutex
		errCount := 0

		for i := 0; i < requests; i++ {
			reqStart := time.Now()
			_, err := nc.Request(subject, payload, 5*time.Second)
			lat := time.Since(reqStart)
			if err != nil {
				errCount++
				continue
			}
			mu.Lock()
			latencies = append(latencies, lat)
			mu.Unlock()
		}

		sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })

		percentile := func(p float64) time.Duration {
			if len(latencies) == 0 {
				return 0
			}
			idx := int(math.Ceil(p/100*float64(len(latencies)))) - 1
			if idx < 0 {
				idx = 0
			}
			return latencies[idx]
		}

		var avg time.Duration
		for _, l := range latencies {
			avg += l
		}
		if len(latencies) > 0 {
			avg /= time.Duration(len(latencies))
		}

		result := map[string]any{
			"subject":      subject,
			"requests":     requests,
			"payload_size": payloadSize,
			"successful":   len(latencies),
			"errors":       errCount,
			"avg":          avg.String(),
			"p50":          percentile(50).String(),
			"p95":          percentile(95).String(),
			"p99":          percentile(99).String(),
			"min":          percentile(0).String(),
			"max":          percentile(100).String(),
			"duration":     time.Since(start).String(),
		}

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "bench_request_reply_start", Target: subject, Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, result, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "latency_mesh_probe_start",
		Description: "Probe NATS server latency with multiple round-trip samples",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input LatencyProbeInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "latency_mesh_probe_start", policy.OpRead); err != nil {
			return nil, nil, err
		}

		nc, err := d.connMgr.GetConn(input.Context)
		if err != nil {
			return nil, nil, err
		}

		samples := input.Samples
		if samples <= 0 {
			samples = 100
		}
		if samples > 1000 {
			samples = 1000
		}

		subject := "_LATPROBE." + nc.NewInbox()
		sub, err := nc.Subscribe(subject, func(msg *nats.Msg) {
			msg.Respond(nil)
		})
		if err != nil {
			return nil, nil, errors.Newf(errors.InternalError, "subscribe failed: %v", err)
		}
		defer sub.Unsubscribe()
		nc.Flush()

		latencies := make([]time.Duration, 0, samples)
		for i := 0; i < samples; i++ {
			s := time.Now()
			_, err := nc.Request(subject, nil, 5*time.Second)
			if err == nil {
				latencies = append(latencies, time.Since(s))
			}
		}

		sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })

		pct := func(p float64) string {
			if len(latencies) == 0 {
				return "N/A"
			}
			idx := int(math.Ceil(p/100*float64(len(latencies)))) - 1
			if idx < 0 {
				idx = 0
			}
			return latencies[idx].String()
		}

		serverInfo, _ := d.connMgr.GetServerInfo(input.Context)

		result := map[string]any{
			"samples":    len(latencies),
			"server":     serverInfo,
			"p50":        pct(50),
			"p95":        pct(95),
			"p99":        pct(99),
			"min":        pct(0),
			"max":        pct(100),
			"duration":   time.Since(start).String(),
		}

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "latency_mesh_probe_start", Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, result, nil
	})
}
