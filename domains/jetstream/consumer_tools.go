package jetstream

import (
	"context"
	"time"

	"github.com/ducmami/dmcp-nats/internal/audit"
	"github.com/ducmami/dmcp-nats/internal/errors"
	"github.com/ducmami/dmcp-nats/internal/policy"
	"github.com/ducmami/dmcp-nats/pkg/types"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/nats-io/nats.go/jetstream"
)

type ConsumerListInput struct {
	Context string `json:"context,omitempty" jsonschema:"NATS context name, uses active if empty"`
	Stream  string `json:"stream" jsonschema:"stream name to list consumers for"`
}

type ConsumerGetInput struct {
	Context  string `json:"context,omitempty" jsonschema:"NATS context name, uses active if empty"`
	Stream   string `json:"stream" jsonschema:"stream name"`
	Consumer string `json:"consumer" jsonschema:"consumer name"`
}

type ConsumerLagInput struct {
	Context  string `json:"context,omitempty" jsonschema:"NATS context name, uses active if empty"`
	Stream   string `json:"stream" jsonschema:"stream name"`
	Consumer string `json:"consumer" jsonschema:"consumer name"`
}

func (d *Domain) registerConsumerTools(srv *mcp.Server) {
	mcp.AddTool(srv, &mcp.Tool{
		Name:        "js_consumer_list",
		Description: "List all consumers for a JetStream stream with pending counts and delivery info",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input ConsumerListInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "js_consumer_list", policy.OpRead); err != nil {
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

		var consumers []types.ConsumerSummary
		cl := stream.ListConsumers(ctx)
		for ci := range cl.Info() {
			consumers = append(consumers, consumerInfoToSummary(input.Stream, ci))
		}
		if cl.Err() != nil {
			return nil, nil, errors.Newf(errors.InternalError, "listing consumers: %v", cl.Err())
		}

		result := map[string]any{"stream": input.Stream, "consumers": consumers, "total": len(consumers)}
		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "js_consumer_list", Target: input.Stream, Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, result, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "js_consumer_get",
		Description: "Get detailed info about a JetStream consumer including config, delivered/ack state, pending counts",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input ConsumerGetInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "js_consumer_get", policy.OpRead); err != nil {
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

		consumer, err := stream.Consumer(ctx, input.Consumer)
		if err != nil {
			return nil, nil, errors.Newf(errors.ResourceNotFound, "consumer %q not found: %v", input.Consumer, err)
		}

		info, err := consumer.Info(ctx)
		if err != nil {
			return nil, nil, errors.Newf(errors.InternalError, "getting consumer info: %v", err)
		}

		summary := consumerInfoToSummary(input.Stream, info)
		summary.Config = consumerConfigToType(&info.Config)

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "js_consumer_get", Target: input.Stream + "/" + input.Consumer, Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, summary, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "js_consumer_get_lag_report",
		Description: "Get a lag report for a consumer showing pending messages, ack state, and lag percentage",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input ConsumerLagInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "js_consumer_get_lag_report", policy.OpRead); err != nil {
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

		consumer, err := stream.Consumer(ctx, input.Consumer)
		if err != nil {
			return nil, nil, errors.Newf(errors.ResourceNotFound, "consumer %q not found: %v", input.Consumer, err)
		}

		ci, err := consumer.Info(ctx)
		if err != nil {
			return nil, nil, errors.Newf(errors.InternalError, "getting consumer info: %v", err)
		}

		var lagPct float64
		if si.State.Msgs > 0 {
			lagPct = float64(ci.NumPending) / float64(si.State.Msgs) * 100
		}

		report := types.ConsumerLagReport{
			StreamName:     input.Stream,
			ConsumerName:   input.Consumer,
			NumPending:     ci.NumPending,
			NumAckPending:  ci.NumAckPending,
			NumRedelivered: ci.NumRedelivered,
			LastDelivered:  ci.Delivered.Stream,
			LastAcked:      ci.AckFloor.Stream,
			StreamMessages: si.State.Msgs,
			LagPercent:     lagPct,
		}

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "js_consumer_get_lag_report", Target: input.Stream + "/" + input.Consumer, Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, report, nil
	})
}

func consumerInfoToSummary(stream string, info *jetstream.ConsumerInfo) types.ConsumerSummary {
	s := types.ConsumerSummary{
		StreamName:     stream,
		Name:           info.Name,
		Created:        info.Created,
		NumAckPending:  info.NumAckPending,
		NumRedelivered: info.NumRedelivered,
		NumWaiting:     info.NumWaiting,
		NumPending:     info.NumPending,
		PushBound:      info.PushBound,
		Paused:         info.Paused,
		PauseRemaining: info.PauseRemaining,
		Delivered: types.SequenceInfo{
			Consumer: info.Delivered.Consumer,
			Stream:   info.Delivered.Stream,
		},
		AckFloor: types.SequenceInfo{
			Consumer: info.AckFloor.Consumer,
			Stream:   info.AckFloor.Stream,
		},
	}
	if info.Cluster != nil {
		s.Cluster = &types.ClusterInfo{
			Name:   info.Cluster.Name,
			Leader: info.Cluster.Leader,
		}
		for _, r := range info.Cluster.Replicas {
			s.Cluster.Replicas = append(s.Cluster.Replicas, types.PeerInfo{
				Name:    r.Name,
				Current: r.Current,
				Active:  r.Active,
				Offline: r.Offline,
				Lag:     r.Lag,
			})
		}
	}
	return s
}

func consumerConfigToType(cfg *jetstream.ConsumerConfig) *types.ConsumerConfig {
	return &types.ConsumerConfig{
		Name:              cfg.Name,
		Durable:           cfg.Durable,
		Description:       cfg.Description,
		DeliverPolicy:     cfg.DeliverPolicy.String(),
		AckPolicy:         cfg.AckPolicy.String(),
		AckWait:           cfg.AckWait,
		MaxDeliver:        cfg.MaxDeliver,
		FilterSubject:     cfg.FilterSubject,
		FilterSubjects:    cfg.FilterSubjects,
		ReplayPolicy:      cfg.ReplayPolicy.String(),
		MaxAckPending:     cfg.MaxAckPending,
		MaxWaiting:        cfg.MaxWaiting,
		InactiveThreshold: cfg.InactiveThreshold,
	}
}
