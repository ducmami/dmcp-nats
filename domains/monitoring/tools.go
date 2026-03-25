package monitoring

import (
	"context"
	"encoding/json"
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
	d.registerResources(srv)
}

type MonitorInput struct {
	Context string `json:"context,omitempty" jsonschema:"NATS context name"`
}

func (d *Domain) registerTools(srv *mcp.Server) {
	mcp.AddTool(srv, &mcp.Tool{
		Name:        "monitor_servers",
		Description: "Get server information from all connected NATS servers via system subjects",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input MonitorInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "monitor_servers", policy.OpRead); err != nil {
			return nil, nil, err
		}

		nc, err := d.connMgr.GetConn(input.Context)
		if err != nil {
			return nil, nil, err
		}

		replies, err := sysRequest(nc, "$SYS.REQ.SERVER.PING", 2*time.Second)
		if err != nil {
			serverInfo, err := d.connMgr.GetServerInfo(input.Context)
			if err != nil {
				return nil, nil, err
			}
			d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "monitor_servers", Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
			return nil, map[string]any{"servers": []any{serverInfo}, "total": 1, "source": "connected_server"}, nil
		}

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "monitor_servers", Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, map[string]any{"servers": replies, "total": len(replies)}, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "monitor_streams",
		Description: "Get a summary of all JetStream streams with message counts and health status",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input MonitorInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "monitor_streams", policy.OpRead); err != nil {
			return nil, nil, err
		}

		js, err := d.connMgr.GetJetStream(input.Context)
		if err != nil {
			return nil, nil, err
		}

		var streams []map[string]any
		lister := js.ListStreams(ctx)
		for si := range lister.Info() {
			healthy := true
			if si.Cluster != nil {
				for _, r := range si.Cluster.Replicas {
					if r.Offline || r.Lag > 1000 {
						healthy = false
						break
					}
				}
			}
			streams = append(streams, map[string]any{
				"name":           si.Config.Name,
				"messages":       si.State.Msgs,
				"bytes":          si.State.Bytes,
				"consumers":      si.State.Consumers,
				"replicas":       si.Config.Replicas,
				"healthy":        healthy,
				"first_seq":      si.State.FirstSeq,
				"last_seq":       si.State.LastSeq,
			})
		}

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "monitor_streams", Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, map[string]any{"streams": streams, "total": len(streams)}, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "monitor_consumers",
		Description: "Get a summary of all consumers across all streams with lag and health info",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input MonitorInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "monitor_consumers", policy.OpRead); err != nil {
			return nil, nil, err
		}

		js, err := d.connMgr.GetJetStream(input.Context)
		if err != nil {
			return nil, nil, err
		}

		var consumers []map[string]any
		streamLister := js.ListStreams(ctx)
		for si := range streamLister.Info() {
			stream, err := js.Stream(ctx, si.Config.Name)
			if err != nil {
				continue
			}
			consLister := stream.ListConsumers(ctx)
			for ci := range consLister.Info() {
				var lagPct float64
				if si.State.Msgs > 0 {
					lagPct = float64(ci.NumPending) / float64(si.State.Msgs) * 100
				}
				consumers = append(consumers, map[string]any{
					"stream":          si.Config.Name,
					"name":            ci.Name,
					"num_pending":     ci.NumPending,
					"num_ack_pending": ci.NumAckPending,
					"num_redelivered": ci.NumRedelivered,
					"lag_percent":     lagPct,
					"paused":          ci.Paused,
				})
			}
		}

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "monitor_consumers", Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, map[string]any{"consumers": consumers, "total": len(consumers)}, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "monitor_services",
		Description: "Get a summary of all NATS micro services with instance counts and stats",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input MonitorInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "monitor_services", policy.OpRead); err != nil {
			return nil, nil, err
		}

		nc, err := d.connMgr.GetConn(input.Context)
		if err != nil {
			return nil, nil, err
		}

		statsReplies, err := collectSysReplies(nc, "$SRV.STATS", 2*time.Second)
		if err != nil {
			return nil, nil, errors.Newf(errors.InternalError, "discovering services: %v", err)
		}

		serviceMap := make(map[string]map[string]any)
		for _, data := range statsReplies {
			var stats map[string]any
			if err := json.Unmarshal(data, &stats); err != nil {
				continue
			}
			name, _ := stats["name"].(string)
			if name == "" {
				continue
			}
			if _, ok := serviceMap[name]; !ok {
				serviceMap[name] = map[string]any{
					"name":      name,
					"version":   stats["version"],
					"instances": 0,
				}
			}
			m := serviceMap[name]
			m["instances"] = m["instances"].(int) + 1
		}

		var services []map[string]any
		for _, s := range serviceMap {
			services = append(services, s)
		}

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "monitor_services", Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, map[string]any{"services": services, "total": len(services)}, nil
	})
}

func sysRequest(nc *nats.Conn, subject string, timeout time.Duration) ([]map[string]any, error) {
	replies, err := collectSysReplies(nc, subject, timeout)
	if err != nil {
		return nil, err
	}

	var result []map[string]any
	for _, data := range replies {
		var m map[string]any
		if err := json.Unmarshal(data, &m); err == nil {
			result = append(result, m)
		}
	}
	return result, nil
}

func collectSysReplies(nc *nats.Conn, subject string, timeout time.Duration) ([][]byte, error) {
	inbox := nc.NewRespInbox()
	ch := make(chan *nats.Msg, 64)
	sub, err := nc.ChanSubscribe(inbox, ch)
	if err != nil {
		return nil, err
	}
	defer sub.Unsubscribe()

	if err := nc.PublishRequest(subject, inbox, nil); err != nil {
		return nil, err
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	var collected [][]byte
	for {
		select {
		case msg := <-ch:
			collected = append(collected, msg.Data)
		case <-timer.C:
			return collected, nil
		}
	}
}
