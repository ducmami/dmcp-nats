package jetstream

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
	d.registerStreamTools(srv)
	d.registerConsumerTools(srv)
	d.registerResources(srv)
	registerStreamWriteTools(srv, d)
	registerConsumerWriteTools(srv, d)
}

type StreamListInput struct {
	Context string `json:"context,omitempty" jsonschema:"NATS context name, uses active if empty"`
}

type StreamGetInput struct {
	Context string `json:"context,omitempty" jsonschema:"NATS context name, uses active if empty"`
	Name    string `json:"name" jsonschema:"stream name"`
}

func (d *Domain) registerStreamTools(srv *mcp.Server) {
	mcp.AddTool(srv, &mcp.Tool{
		Name:        "js_stream_list",
		Description: "List all JetStream streams with summary info including message counts, bytes, consumer count",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input StreamListInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "js_stream_list", policy.OpRead); err != nil {
			return nil, nil, err
		}

		js, err := d.connMgr.GetJetStream(input.Context)
		if err != nil {
			return nil, nil, err
		}

		var streams []types.StreamSummary
		sl := js.ListStreams(ctx)
		for si := range sl.Info() {
			streams = append(streams, streamInfoToSummary(si))
		}
		if sl.Err() != nil {
			return nil, nil, errors.Newf(errors.InternalError, "listing streams: %v", sl.Err())
		}

		result := map[string]any{"streams": streams, "total": len(streams)}
		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "js_stream_list", Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, result, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "js_stream_get",
		Description: "Get detailed info about a JetStream stream including config, state, and cluster info",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input StreamGetInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "js_stream_get", policy.OpRead); err != nil {
			return nil, nil, err
		}

		js, err := d.connMgr.GetJetStream(input.Context)
		if err != nil {
			return nil, nil, err
		}

		stream, err := js.Stream(ctx, input.Name)
		if err != nil {
			return nil, nil, errors.Newf(errors.ResourceNotFound, "stream %q not found: %v", input.Name, err)
		}

		info, err := stream.Info(ctx)
		if err != nil {
			return nil, nil, errors.Newf(errors.InternalError, "getting stream info: %v", err)
		}

		summary := streamInfoToSummary(info)
		summary.Config = streamConfigToType(&info.Config)
		summary.State = streamStateToType(&info.State)

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "js_stream_get", Target: input.Name, Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, summary, nil
	})
}

func streamInfoToSummary(info *jetstream.StreamInfo) types.StreamSummary {
	s := types.StreamSummary{
		Name:        info.Config.Name,
		Subjects:    info.Config.Subjects,
		Retention:   info.Config.Retention.String(),
		Storage:     info.Config.Storage.String(),
		Replicas:    info.Config.Replicas,
		Messages:    info.State.Msgs,
		Bytes:       info.State.Bytes,
		FirstSeq:    info.State.FirstSeq,
		LastSeq:     info.State.LastSeq,
		ConsumerCnt: info.State.Consumers,
		Created:     info.Created,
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

func streamConfigToType(cfg *jetstream.StreamConfig) *types.StreamConfig {
	return &types.StreamConfig{
		Name:                 cfg.Name,
		Description:          cfg.Description,
		Subjects:             cfg.Subjects,
		Retention:            cfg.Retention.String(),
		MaxConsumers:         cfg.MaxConsumers,
		MaxMsgs:              cfg.MaxMsgs,
		MaxBytes:             cfg.MaxBytes,
		MaxAge:               cfg.MaxAge,
		MaxMsgsPerSubject:    cfg.MaxMsgsPerSubject,
		MaxMsgSize:           cfg.MaxMsgSize,
		Discard:              cfg.Discard.String(),
		Storage:              cfg.Storage.String(),
		Replicas:             cfg.Replicas,
		NoAck:                cfg.NoAck,
		DuplicateWindow:      cfg.Duplicates,
		Sealed:               cfg.Sealed,
		DenyDelete:           cfg.DenyDelete,
		DenyPurge:            cfg.DenyPurge,
		AllowRollupHeaders:   cfg.AllowRollup,
		AllowDirect:          cfg.AllowDirect,
		MirrorDirect:         cfg.MirrorDirect,
		DiscardNewPerSubject: cfg.DiscardNewPerSubject,
	}
}

func streamStateToType(st *jetstream.StreamState) *types.StreamState {
	return &types.StreamState{
		Messages:    st.Msgs,
		Bytes:       st.Bytes,
		FirstSeq:    st.FirstSeq,
		FirstTime:   st.FirstTime,
		LastSeq:     st.LastSeq,
		LastTime:    st.LastTime,
		Consumers:   st.Consumers,
		NumDeleted:  int(st.NumDeleted),
		NumSubjects: st.NumSubjects,
	}
}
