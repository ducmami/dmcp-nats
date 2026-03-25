package jetstream

import (
	"context"
	"time"

	"github.com/ducmami/dmcp-nats/internal/audit"
	"github.com/ducmami/dmcp-nats/internal/errors"
	"github.com/ducmami/dmcp-nats/internal/policy"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/nats-io/nats.go/jetstream"
)

type ConsumerCreateInput struct {
	Context        string   `json:"context,omitempty" jsonschema:"NATS context name"`
	Stream         string   `json:"stream" jsonschema:"stream name"`
	Name           string   `json:"name" jsonschema:"consumer name"`
	Description    string   `json:"description,omitempty" jsonschema:"consumer description"`
	Durable        bool     `json:"durable,omitempty" jsonschema:"create as durable consumer, default true"`
	FilterSubject  string   `json:"filter_subject,omitempty" jsonschema:"subject filter"`
	FilterSubjects []string `json:"filter_subjects,omitempty" jsonschema:"multiple subject filters"`
	DeliverPolicy  string   `json:"deliver_policy,omitempty" jsonschema:"all, last, new, by_start_sequence, by_start_time"`
	AckPolicy      string   `json:"ack_policy,omitempty" jsonschema:"explicit, none, all"`
	MaxDeliver     int      `json:"max_deliver,omitempty" jsonschema:"max delivery attempts"`
	MaxAckPending  int      `json:"max_ack_pending,omitempty" jsonschema:"max outstanding acks"`
	AckWait        string   `json:"ack_wait,omitempty" jsonschema:"ack wait duration, e.g. 30s"`
	DryRun         bool     `json:"dry_run,omitempty" jsonschema:"validate config without creating"`
}

type ConsumerUpdateInput struct {
	Context       string `json:"context,omitempty" jsonschema:"NATS context name"`
	Stream        string `json:"stream" jsonschema:"stream name"`
	Name          string `json:"name" jsonschema:"consumer name"`
	Description   string `json:"description,omitempty" jsonschema:"new description"`
	MaxDeliver    int    `json:"max_deliver,omitempty" jsonschema:"new max delivery attempts"`
	MaxAckPending int    `json:"max_ack_pending,omitempty" jsonschema:"new max outstanding acks"`
	AckWait       string `json:"ack_wait,omitempty" jsonschema:"new ack wait duration"`
	DryRun        bool   `json:"dry_run,omitempty" jsonschema:"validate config without applying"`
}

type ConsumerDeleteInput struct {
	Context  string `json:"context,omitempty" jsonschema:"NATS context name"`
	Stream   string `json:"stream" jsonschema:"stream name"`
	Name     string `json:"name" jsonschema:"consumer name to delete"`
	Confirm  bool   `json:"confirm" jsonschema:"must be true to confirm deletion"`
}

type ConsumerPauseInput struct {
	Context  string `json:"context,omitempty" jsonschema:"NATS context name"`
	Stream   string `json:"stream" jsonschema:"stream name"`
	Name     string `json:"name" jsonschema:"consumer name"`
	Duration string `json:"duration,omitempty" jsonschema:"pause duration, e.g. 5m"`
}

type ConsumerResumeInput struct {
	Context  string `json:"context,omitempty" jsonschema:"NATS context name"`
	Stream   string `json:"stream" jsonschema:"stream name"`
	Name     string `json:"name" jsonschema:"consumer name to resume"`
}

func registerConsumerWriteTools(srv *mcp.Server, d *Domain) {
	mcp.AddTool(srv, &mcp.Tool{
		Name:        "js_consumer_create",
		Description: "Create a new JetStream consumer on a stream. Use dry_run=true to validate without creating.",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input ConsumerCreateInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "js_consumer_create", policy.OpWrite); err != nil {
			return nil, nil, err
		}

		cfg := jetstream.ConsumerConfig{
			Name:        input.Name,
			Description: input.Description,
		}
		if input.Durable || input.Name != "" {
			cfg.Durable = input.Name
		}
		if input.FilterSubject != "" {
			cfg.FilterSubject = input.FilterSubject
		}
		if len(input.FilterSubjects) > 0 {
			cfg.FilterSubjects = input.FilterSubjects
		}
		switch input.DeliverPolicy {
		case "last":
			cfg.DeliverPolicy = jetstream.DeliverLastPolicy
		case "new":
			cfg.DeliverPolicy = jetstream.DeliverNewPolicy
		default:
			cfg.DeliverPolicy = jetstream.DeliverAllPolicy
		}
		switch input.AckPolicy {
		case "none":
			cfg.AckPolicy = jetstream.AckNonePolicy
		case "all":
			cfg.AckPolicy = jetstream.AckAllPolicy
		default:
			cfg.AckPolicy = jetstream.AckExplicitPolicy
		}
		if input.MaxDeliver > 0 {
			cfg.MaxDeliver = input.MaxDeliver
		}
		if input.MaxAckPending > 0 {
			cfg.MaxAckPending = input.MaxAckPending
		}
		if input.AckWait != "" {
			aw, err := time.ParseDuration(input.AckWait)
			if err != nil {
				return nil, nil, errors.Newf(errors.ValidationFailed, "invalid ack_wait: %v", err)
			}
			cfg.AckWait = aw
		}

		if input.DryRun {
			return nil, map[string]any{"dry_run": true, "config": consumerConfigToType(&cfg), "valid": true}, nil
		}

		js, err := d.connMgr.GetJetStream(input.Context)
		if err != nil {
			return nil, nil, err
		}

		stream, err := js.Stream(ctx, input.Stream)
		if err != nil {
			return nil, nil, errors.Newf(errors.ResourceNotFound, "stream %q not found: %v", input.Stream, err)
		}

		consumer, err := stream.CreateConsumer(ctx, cfg)
		if err != nil {
			return nil, nil, errors.Newf(errors.InternalError, "creating consumer: %v", err)
		}

		info, _ := consumer.Info(ctx)
		summary := consumerInfoToSummary(input.Stream, info)
		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "js_consumer_create", Target: input.Stream + "/" + input.Name, Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, summary, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "js_consumer_update",
		Description: "Update an existing JetStream consumer configuration. Use dry_run=true to preview changes.",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input ConsumerUpdateInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "js_consumer_update", policy.OpWrite); err != nil {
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

		consumer, err := stream.Consumer(ctx, input.Name)
		if err != nil {
			return nil, nil, errors.Newf(errors.ResourceNotFound, "consumer %q not found: %v", input.Name, err)
		}

		info, err := consumer.Info(ctx)
		if err != nil {
			return nil, nil, errors.Newf(errors.InternalError, "getting consumer info: %v", err)
		}

		cfg := info.Config
		if input.Description != "" {
			cfg.Description = input.Description
		}
		if input.MaxDeliver > 0 {
			cfg.MaxDeliver = input.MaxDeliver
		}
		if input.MaxAckPending > 0 {
			cfg.MaxAckPending = input.MaxAckPending
		}
		if input.AckWait != "" {
			aw, err := time.ParseDuration(input.AckWait)
			if err != nil {
				return nil, nil, errors.Newf(errors.ValidationFailed, "invalid ack_wait: %v", err)
			}
			cfg.AckWait = aw
		}

		if input.DryRun {
			oldCfg := consumerConfigToType(&info.Config)
			newCfg := consumerConfigToType(&cfg)
			return nil, map[string]any{"dry_run": true, "old_config": oldCfg, "new_config": newCfg}, nil
		}

		updated, err := stream.CreateOrUpdateConsumer(ctx, cfg)
		if err != nil {
			return nil, nil, errors.Newf(errors.InternalError, "updating consumer: %v", err)
		}

		updatedInfo, _ := updated.Info(ctx)
		summary := consumerInfoToSummary(input.Stream, updatedInfo)
		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "js_consumer_update", Target: input.Stream + "/" + input.Name, Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, summary, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "js_consumer_delete",
		Description: "Delete a JetStream consumer. Requires confirm=true.",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input ConsumerDeleteInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "js_consumer_delete", policy.OpDestructive); err != nil {
			return nil, nil, err
		}
		if !input.Confirm {
			return nil, nil, errors.New(errors.DestructiveApprovalRequired, "set confirm=true to delete consumer "+input.Name)
		}

		js, err := d.connMgr.GetJetStream(input.Context)
		if err != nil {
			return nil, nil, err
		}

		stream, err := js.Stream(ctx, input.Stream)
		if err != nil {
			return nil, nil, errors.Newf(errors.ResourceNotFound, "stream %q not found: %v", input.Stream, err)
		}

		if err := stream.DeleteConsumer(ctx, input.Name); err != nil {
			return nil, nil, errors.Newf(errors.InternalError, "deleting consumer: %v", err)
		}

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "js_consumer_delete", Target: input.Stream + "/" + input.Name, Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, map[string]any{"deleted": input.Name, "stream": input.Stream, "status": "ok"}, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "js_consumer_pause",
		Description: "Pause a JetStream consumer for a specified duration",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input ConsumerPauseInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "js_consumer_pause", policy.OpWrite); err != nil {
			return nil, nil, err
		}

		dur := 5 * time.Minute
		if input.Duration != "" {
			var err error
			dur, err = time.ParseDuration(input.Duration)
			if err != nil {
				return nil, nil, errors.Newf(errors.ValidationFailed, "invalid duration: %v", err)
			}
		}

		js, err := d.connMgr.GetJetStream(input.Context)
		if err != nil {
			return nil, nil, err
		}

		stream, err := js.Stream(ctx, input.Stream)
		if err != nil {
			return nil, nil, errors.Newf(errors.ResourceNotFound, "stream %q not found: %v", input.Stream, err)
		}

		consumer, err := stream.Consumer(ctx, input.Name)
		if err != nil {
			return nil, nil, errors.Newf(errors.ResourceNotFound, "consumer %q not found: %v", input.Name, err)
		}

		pauseUntil := time.Now().Add(dur)
		info, err := consumer.Info(ctx)
		_ = info
		if err != nil {
			return nil, nil, errors.Newf(errors.InternalError, "getting consumer info: %v", err)
		}

		cfg := info.Config
		cfg.PauseUntil = &pauseUntil
		_, err = stream.CreateOrUpdateConsumer(ctx, cfg)
		if err != nil {
			return nil, nil, errors.Newf(errors.InternalError, "pausing consumer: %v", err)
		}

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "js_consumer_pause", Target: input.Stream + "/" + input.Name, Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, map[string]any{"paused": input.Name, "stream": input.Stream, "pause_until": pauseUntil, "status": "ok"}, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "js_consumer_resume",
		Description: "Resume a paused JetStream consumer",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input ConsumerResumeInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "js_consumer_resume", policy.OpWrite); err != nil {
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

		consumer, err := stream.Consumer(ctx, input.Name)
		if err != nil {
			return nil, nil, errors.Newf(errors.ResourceNotFound, "consumer %q not found: %v", input.Name, err)
		}

		info, err := consumer.Info(ctx)
		if err != nil {
			return nil, nil, errors.Newf(errors.InternalError, "getting consumer info: %v", err)
		}

		cfg := info.Config
		cfg.PauseUntil = nil
		_, err = stream.CreateOrUpdateConsumer(ctx, cfg)
		if err != nil {
			return nil, nil, errors.Newf(errors.InternalError, "resuming consumer: %v", err)
		}

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "js_consumer_resume", Target: input.Stream + "/" + input.Name, Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, map[string]any{"resumed": input.Name, "stream": input.Stream, "status": "ok"}, nil
	})
}
