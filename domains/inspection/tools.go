package inspection

import (
	"context"
	"time"

	"github.com/ducmami/dmcp-nats/internal/audit"
	nctx "github.com/ducmami/dmcp-nats/internal/context"
	"github.com/ducmami/dmcp-nats/internal/connection"
	"github.com/ducmami/dmcp-nats/internal/errors"
	"github.com/ducmami/dmcp-nats/internal/policy"
	"github.com/ducmami/dmcp-nats/pkg/types"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/nats-io/nats.go/jetstream"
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

type SystemAccountInput struct {
	Context string `json:"context,omitempty" jsonschema:"NATS context name"`
}

type StreamHealthInput struct {
	Context string `json:"context,omitempty" jsonschema:"NATS context name"`
	Stream  string `json:"stream,omitempty" jsonschema:"specific stream name, or empty for all"`
}

type ConsumerHealthInput struct {
	Context  string `json:"context,omitempty" jsonschema:"NATS context name"`
	Stream   string `json:"stream" jsonschema:"stream name"`
	Consumer string `json:"consumer,omitempty" jsonschema:"specific consumer, or empty for all in stream"`
}

func (d *Domain) registerTools(srv *mcp.Server) {
	mcp.AddTool(srv, &mcp.Tool{
		Name:        "inspect_system_account",
		Description: "Deep inspection of the NATS account: JetStream limits, usage, API stats, and capabilities",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input SystemAccountInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "inspect_system_account", policy.OpRead); err != nil {
			return nil, nil, err
		}

		serverInfo, _ := d.connMgr.GetServerInfo(input.Context)
		accountInfo, err := d.connMgr.GetAccountInfo(input.Context)
		if err != nil {
			return nil, nil, err
		}

		report := map[string]any{
			"timestamp": time.Now().UTC(),
			"server":    serverInfo,
			"account":   accountInfo,
		}

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "inspect_system_account", Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, report, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "inspect_stream_health",
		Description: "Inspect stream health: replica status, lag, message counts, and potential issues",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input StreamHealthInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "inspect_stream_health", policy.OpRead); err != nil {
			return nil, nil, err
		}

		js, err := d.connMgr.GetJetStream(input.Context)
		if err != nil {
			return nil, nil, err
		}

		var reports []types.StreamHealthReport

		if input.Stream != "" {
			stream, err := js.Stream(ctx, input.Stream)
			if err != nil {
				return nil, nil, errors.Newf(errors.ResourceNotFound, "stream %q not found: %v", input.Stream, err)
			}
			info, err := stream.Info(ctx)
			if err != nil {
				return nil, nil, errors.Newf(errors.InternalError, "getting stream info: %v", err)
			}
			reports = append(reports, buildStreamHealthReport(info))
		} else {
			lister := js.ListStreams(ctx)
			for si := range lister.Info() {
				reports = append(reports, buildStreamHealthReport(si))
			}
		}

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "inspect_stream_health", Target: input.Stream, Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, map[string]any{"reports": reports, "total": len(reports)}, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "inspect_consumer_health",
		Description: "Inspect consumer health: lag, ack pending, redeliveries, and diagnostic recommendations",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input ConsumerHealthInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "inspect_consumer_health", policy.OpRead); err != nil {
			return nil, nil, err
		}

		js, err := d.connMgr.GetJetStream(input.Context)
		if err != nil {
			return nil, nil, err
		}

		stream, err := js.Stream(ctx, input.Stream)
		if err != nil {
			return nil, nil, errors.Newf(errors.ResourceNotFound, "stream %q not found: %v", input.Stream, err)
		}

		si, err := stream.Info(ctx)
		if err != nil {
			return nil, nil, errors.Newf(errors.InternalError, "getting stream info: %v", err)
		}

		var reports []types.ConsumerHealthReport

		if input.Consumer != "" {
			consumer, err := stream.Consumer(ctx, input.Consumer)
			if err != nil {
				return nil, nil, errors.Newf(errors.ResourceNotFound, "consumer %q not found: %v", input.Consumer, err)
			}
			ci, err := consumer.Info(ctx)
			if err != nil {
				return nil, nil, errors.Newf(errors.InternalError, "getting consumer info: %v", err)
			}
			reports = append(reports, buildConsumerHealth(input.Stream, si, ci))
		} else {
			consLister := stream.ListConsumers(ctx)
			for ci := range consLister.Info() {
				reports = append(reports, buildConsumerHealth(input.Stream, si, ci))
			}
		}

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "inspect_consumer_health", Target: input.Stream, Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, map[string]any{"stream": input.Stream, "reports": reports, "total": len(reports)}, nil
	})
}

func buildStreamHealthReport(info *jetstream.StreamInfo) types.StreamHealthReport {
	r := types.StreamHealthReport{
		Name:          info.Config.Name,
		Messages:      info.State.Msgs,
		Bytes:         info.State.Bytes,
		ConsumerCount: info.State.Consumers,
		ReplicaCount:  info.Config.Replicas,
		AllReplicasOK: true,
		HasLeader:     true,
	}

	if info.Cluster != nil {
		r.HasLeader = info.Cluster.Leader != ""
		for _, rep := range info.Cluster.Replicas {
			r.LagTotal += rep.Lag
			if rep.Offline || !rep.Current {
				r.AllReplicasOK = false
			}
		}
	}

	return r
}

func buildConsumerHealth(stream string, si *jetstream.StreamInfo, ci *jetstream.ConsumerInfo) types.ConsumerHealthReport {
	var lagPct float64
	if si.State.Msgs > 0 {
		lagPct = float64(ci.NumPending) / float64(si.State.Msgs) * 100
	}

	r := types.ConsumerHealthReport{
		StreamName:     stream,
		ConsumerName:   ci.Name,
		NumPending:     ci.NumPending,
		NumAckPending:  ci.NumAckPending,
		NumRedelivered: ci.NumRedelivered,
		LagPercent:     lagPct,
		Healthy:        true,
	}

	if ci.NumPending > 10000 {
		r.Healthy = false
		r.Issues = append(r.Issues, "high pending message count (>10000)")
	}
	if ci.NumAckPending > 1000 {
		r.Healthy = false
		r.Issues = append(r.Issues, "high ack pending count (>1000)")
	}
	if ci.NumRedelivered > 100 {
		r.Issues = append(r.Issues, "high redelivery count, possible poison messages")
	}
	if lagPct > 50 {
		r.Healthy = false
		r.Issues = append(r.Issues, "consumer lag exceeds 50% of stream")
	}

	return r
}
