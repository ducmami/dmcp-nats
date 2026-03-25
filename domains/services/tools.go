package services

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/ducmami/dmcp-nats/internal/audit"
	nctx "github.com/ducmami/dmcp-nats/internal/context"
	"github.com/ducmami/dmcp-nats/internal/connection"
	"github.com/ducmami/dmcp-nats/internal/errors"
	"github.com/ducmami/dmcp-nats/internal/policy"
	"github.com/ducmami/dmcp-nats/pkg/types"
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

type SvcListInput struct {
	Context string `json:"context,omitempty" jsonschema:"NATS context name"`
}
type SvcGetInput struct {
	Context string `json:"context,omitempty" jsonschema:"NATS context name"`
	Name    string `json:"name" jsonschema:"service name"`
}
type SvcPingInput struct {
	Context string `json:"context,omitempty" jsonschema:"NATS context name"`
	Name    string `json:"name" jsonschema:"service name to ping"`
}
type SvcStatsInput struct {
	Context string `json:"context,omitempty" jsonschema:"NATS context name"`
	Name    string `json:"name" jsonschema:"service name"`
}
type SvcRequestInput struct {
	Context string            `json:"context,omitempty" jsonschema:"NATS context name"`
	Subject string            `json:"subject" jsonschema:"service subject to send request to"`
	Payload string            `json:"payload" jsonschema:"request payload"`
	Headers map[string]string `json:"headers,omitempty" jsonschema:"optional request headers"`
	Timeout string            `json:"timeout,omitempty" jsonschema:"timeout duration, default 5s"`
}

func (d *Domain) registerTools(srv *mcp.Server) {
	mcp.AddTool(srv, &mcp.Tool{
		Name:        "svc_list",
		Description: "Discover NATS micro services via the $SRV.INFO subject",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input SvcListInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "svc_list", policy.OpRead); err != nil {
			return nil, nil, err
		}

		nc, err := d.connMgr.GetConn(input.Context)
		if err != nil {
			return nil, nil, err
		}

		services, err := discoverServices(nc, "$SRV.INFO", 2*time.Second)
		if err != nil {
			return nil, nil, err
		}

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "svc_list", Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, map[string]any{"services": services, "total": len(services)}, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "svc_get",
		Description: "Get detailed info about a specific NATS micro service",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input SvcGetInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "svc_get", policy.OpRead); err != nil {
			return nil, nil, err
		}

		nc, err := d.connMgr.GetConn(input.Context)
		if err != nil {
			return nil, nil, err
		}

		subject := fmt.Sprintf("$SRV.INFO.%s", input.Name)
		services, err := discoverServices(nc, subject, 2*time.Second)
		if err != nil {
			return nil, nil, err
		}
		if len(services) == 0 {
			return nil, nil, errors.Newf(errors.ResourceNotFound, "service %q not found", input.Name)
		}

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "svc_get", Target: input.Name, Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, map[string]any{"service": services[0], "instances": len(services)}, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "svc_ping",
		Description: "Ping a NATS micro service and measure response time",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input SvcPingInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "svc_ping", policy.OpRead); err != nil {
			return nil, nil, err
		}

		nc, err := d.connMgr.GetConn(input.Context)
		if err != nil {
			return nil, nil, err
		}

		subject := fmt.Sprintf("$SRV.PING.%s", input.Name)
		pingStart := time.Now()
		reply, err := nc.Request(subject, nil, 3*time.Second)
		rtt := time.Since(pingStart)

		if err != nil {
			return nil, nil, errors.Newf(errors.Timeout, "ping failed: %v", err)
		}

		var ping types.ServicePingResult
		if err := json.Unmarshal(reply.Data, &ping); err != nil {
			ping = types.ServicePingResult{Name: input.Name}
		}
		ping.RTT = rtt.Nanoseconds()

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "svc_ping", Target: input.Name, Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, ping, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "svc_stats",
		Description: "Get statistics for a NATS micro service including request counts and processing times",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input SvcStatsInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "svc_stats", policy.OpRead); err != nil {
			return nil, nil, err
		}

		nc, err := d.connMgr.GetConn(input.Context)
		if err != nil {
			return nil, nil, err
		}

		subject := fmt.Sprintf("$SRV.STATS.%s", input.Name)
		collected, err := collectReplies(nc, subject, 2*time.Second)
		if err != nil {
			return nil, nil, err
		}

		var stats []types.ServiceStats
		for _, data := range collected {
			var s types.ServiceStats
			if err := json.Unmarshal(data, &s); err == nil {
				stats = append(stats, s)
			}
		}

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "svc_stats", Target: input.Name, Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, map[string]any{"name": input.Name, "stats": stats, "instances": len(stats)}, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "svc_request",
		Description: "Send a request to a NATS service endpoint and wait for a reply",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input SvcRequestInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "svc_request", policy.OpWrite); err != nil {
			return nil, nil, err
		}

		nc, err := d.connMgr.GetConn(input.Context)
		if err != nil {
			return nil, nil, err
		}

		timeout := 5 * time.Second
		if input.Timeout != "" {
			timeout, err = time.ParseDuration(input.Timeout)
			if err != nil {
				return nil, nil, errors.Newf(errors.ValidationFailed, "invalid timeout: %v", err)
			}
		}

		msg := &nats.Msg{Subject: input.Subject, Data: []byte(input.Payload)}
		if len(input.Headers) > 0 {
			msg.Header = nats.Header{}
			for k, v := range input.Headers {
				msg.Header.Set(k, v)
			}
		}

		reply, err := nc.RequestMsg(msg, timeout)
		if err != nil {
			return nil, nil, errors.Newf(errors.Timeout, "service request failed: %v", err)
		}

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "svc_request", Target: input.Subject, Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, map[string]any{
			"subject":  input.Subject,
			"reply":    string(reply.Data),
			"bytes":    len(reply.Data),
			"duration": time.Since(start).String(),
		}, nil
	})
}

func discoverServices(nc *nats.Conn, subject string, timeout time.Duration) ([]types.ServiceInfo, error) {
	collected, err := collectReplies(nc, subject, timeout)
	if err != nil {
		return nil, err
	}

	var services []types.ServiceInfo
	for _, data := range collected {
		var info types.ServiceInfo
		if err := json.Unmarshal(data, &info); err == nil {
			services = append(services, info)
		}
	}
	return services, nil
}

func collectReplies(nc *nats.Conn, subject string, timeout time.Duration) ([][]byte, error) {
	inbox := nc.NewRespInbox()
	ch := make(chan *nats.Msg, 64)
	sub, err := nc.ChanSubscribe(inbox, ch)
	if err != nil {
		return nil, errors.Newf(errors.InternalError, "subscribe failed: %v", err)
	}
	defer sub.Unsubscribe()

	if err := nc.PublishRequest(subject, inbox, nil); err != nil {
		return nil, errors.Newf(errors.InternalError, "publish failed: %v", err)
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
