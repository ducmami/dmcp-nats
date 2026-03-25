package messaging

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
}

type PublishInput struct {
	Context string            `json:"context,omitempty" jsonschema:"NATS context name"`
	Subject string            `json:"subject" jsonschema:"subject to publish to"`
	Payload string            `json:"payload" jsonschema:"message payload (string or JSON)"`
	Headers map[string]string `json:"headers,omitempty" jsonschema:"optional message headers"`
	Reply   string            `json:"reply,omitempty" jsonschema:"optional reply subject"`
}

type RequestInput struct {
	Context string            `json:"context,omitempty" jsonschema:"NATS context name"`
	Subject string            `json:"subject" jsonschema:"subject to send request to"`
	Payload string            `json:"payload" jsonschema:"request payload"`
	Headers map[string]string `json:"headers,omitempty" jsonschema:"optional message headers"`
	Timeout string            `json:"timeout,omitempty" jsonschema:"timeout duration, default 5s"`
}

type SubscribeInput struct {
	Context     string `json:"context,omitempty" jsonschema:"NATS context name"`
	Subject     string `json:"subject" jsonschema:"subject to subscribe to"`
	MaxMessages int    `json:"max_messages,omitempty" jsonschema:"max messages to receive, default 10"`
	MaxDuration string `json:"max_duration,omitempty" jsonschema:"max duration to listen, default 5s"`
}

type PublishBatchInput struct {
	Context  string            `json:"context,omitempty" jsonschema:"NATS context name"`
	Subject  string            `json:"subject" jsonschema:"subject to publish to"`
	Messages []string          `json:"messages" jsonschema:"list of message payloads"`
	Headers  map[string]string `json:"headers,omitempty" jsonschema:"optional headers applied to all messages"`
}

func (d *Domain) registerTools(srv *mcp.Server) {
	mcp.AddTool(srv, &mcp.Tool{
		Name:        "msg_publish",
		Description: "Publish a message to a NATS subject with optional headers",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input PublishInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "msg_publish", policy.OpWrite); err != nil {
			return nil, nil, err
		}

		nc, err := d.connMgr.GetConn(input.Context)
		if err != nil {
			return nil, nil, err
		}

		msg := &nats.Msg{
			Subject: input.Subject,
			Data:    []byte(input.Payload),
		}
		if input.Reply != "" {
			msg.Reply = input.Reply
		}
		if len(input.Headers) > 0 {
			msg.Header = nats.Header{}
			for k, v := range input.Headers {
				msg.Header.Set(k, v)
			}
		}

		if err := nc.PublishMsg(msg); err != nil {
			return nil, nil, errors.Newf(errors.InternalError, "publish failed: %v", err)
		}

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "msg_publish", Target: input.Subject, Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, map[string]any{"subject": input.Subject, "status": "published", "bytes": len(input.Payload)}, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "msg_request",
		Description: "Send a request to a NATS subject and wait for a reply",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input RequestInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "msg_request", policy.OpRead); err != nil {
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

		msg := &nats.Msg{
			Subject: input.Subject,
			Data:    []byte(input.Payload),
		}
		if len(input.Headers) > 0 {
			msg.Header = nats.Header{}
			for k, v := range input.Headers {
				msg.Header.Set(k, v)
			}
		}

		reply, err := nc.RequestMsg(msg, timeout)
		if err != nil {
			return nil, nil, errors.Newf(errors.Timeout, "request failed: %v", err)
		}

		var headers map[string]string
		if reply.Header != nil {
			headers = make(map[string]string)
			for k := range reply.Header {
				headers[k] = reply.Header.Get(k)
			}
		}

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "msg_request", Target: input.Subject, Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, map[string]any{
			"subject":  input.Subject,
			"reply":    string(reply.Data),
			"headers":  headers,
			"bytes":    len(reply.Data),
			"duration": time.Since(start).String(),
		}, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "msg_subscribe_start",
		Description: "Subscribe to a subject and collect messages up to max_messages or max_duration (bounded, safe)",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input SubscribeInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "msg_subscribe_start", policy.OpRead); err != nil {
			return nil, nil, err
		}

		nc, err := d.connMgr.GetConn(input.Context)
		if err != nil {
			return nil, nil, err
		}

		maxMsgs := 10
		if input.MaxMessages > 0 {
			maxMsgs = input.MaxMessages
		}
		if maxMsgs > 100 {
			maxMsgs = 100
		}

		maxDur := 5 * time.Second
		if input.MaxDuration != "" {
			maxDur, err = time.ParseDuration(input.MaxDuration)
			if err != nil {
				return nil, nil, errors.Newf(errors.ValidationFailed, "invalid max_duration: %v", err)
			}
		}
		if maxDur > 30*time.Second {
			maxDur = 30 * time.Second
		}

		collected := make([]map[string]any, 0)
		ch := make(chan *nats.Msg, maxMsgs)

		sub, err := nc.ChanSubscribe(input.Subject, ch)
		if err != nil {
			return nil, nil, errors.Newf(errors.InternalError, "subscribe failed: %v", err)
		}
		defer sub.Unsubscribe()

		timer := time.NewTimer(maxDur)
		defer timer.Stop()

	loop:
		for len(collected) < maxMsgs {
			select {
			case msg := <-ch:
				entry := map[string]any{
					"subject": msg.Subject,
					"data":    string(msg.Data),
					"time":    time.Now().UTC(),
				}
				if msg.Reply != "" {
					entry["reply"] = msg.Reply
				}
				if msg.Header != nil {
					h := make(map[string]string)
					for k := range msg.Header {
						h[k] = msg.Header.Get(k)
					}
					entry["headers"] = h
				}
				collected = append(collected, entry)
			case <-timer.C:
				break loop
			case <-ctx.Done():
				break loop
			}
		}

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "msg_subscribe_start", Target: input.Subject, Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, map[string]any{
			"subject":  input.Subject,
			"messages": collected,
			"count":    len(collected),
			"duration": time.Since(start).String(),
		}, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "msg_publish_batch",
		Description: "Publish multiple messages to a NATS subject in batch",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input PublishBatchInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "msg_publish_batch", policy.OpWrite); err != nil {
			return nil, nil, err
		}

		nc, err := d.connMgr.GetConn(input.Context)
		if err != nil {
			return nil, nil, err
		}

		published := 0
		for _, payload := range input.Messages {
			msg := &nats.Msg{Subject: input.Subject, Data: []byte(payload)}
			if len(input.Headers) > 0 {
				msg.Header = nats.Header{}
				for k, v := range input.Headers {
					msg.Header.Set(k, v)
				}
			}
			if err := nc.PublishMsg(msg); err != nil {
				return nil, nil, errors.Newf(errors.InternalError, "batch publish failed at msg %d: %v", published, err)
			}
			published++
		}

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "msg_publish_batch", Target: input.Subject, Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, map[string]any{"subject": input.Subject, "published": published, "status": "ok"}, nil
	})
}

func toJSON(v any) string {
	data, _ := json.MarshalIndent(v, "", "  ")
	return string(data)
}
