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

type StreamCreateInput struct {
	Context     string   `json:"context,omitempty" jsonschema:"NATS context name"`
	Name        string   `json:"name" jsonschema:"stream name"`
	Subjects    []string `json:"subjects" jsonschema:"subjects to capture"`
	Description string   `json:"description,omitempty" jsonschema:"stream description"`
	Storage     string   `json:"storage,omitempty" jsonschema:"file or memory, default file"`
	Retention   string   `json:"retention,omitempty" jsonschema:"limits, interest, or workqueue, default limits"`
	Replicas    int      `json:"replicas,omitempty" jsonschema:"number of replicas, default 1"`
	MaxAge      string   `json:"max_age,omitempty" jsonschema:"max message age duration, e.g. 168h"`
	MaxBytes    int64    `json:"max_bytes,omitempty" jsonschema:"max total bytes"`
	MaxMsgs     int64    `json:"max_msgs,omitempty" jsonschema:"max total messages"`
	DryRun      bool     `json:"dry_run,omitempty" jsonschema:"if true, validate config without creating"`
}

type StreamUpdateInput struct {
	Context     string   `json:"context,omitempty" jsonschema:"NATS context name"`
	Name        string   `json:"name" jsonschema:"stream name to update"`
	Description string   `json:"description,omitempty" jsonschema:"new description"`
	Subjects    []string `json:"subjects,omitempty" jsonschema:"new subjects list"`
	MaxAge      string   `json:"max_age,omitempty" jsonschema:"new max age duration"`
	MaxBytes    int64    `json:"max_bytes,omitempty" jsonschema:"new max bytes"`
	MaxMsgs     int64    `json:"max_msgs,omitempty" jsonschema:"new max messages"`
	DryRun      bool     `json:"dry_run,omitempty" jsonschema:"if true, show diff without applying"`
}

type StreamDeleteInput struct {
	Context string `json:"context,omitempty" jsonschema:"NATS context name"`
	Name    string `json:"name" jsonschema:"stream name to delete"`
	Confirm bool   `json:"confirm" jsonschema:"must be true to confirm deletion"`
}

type StreamPurgeInput struct {
	Context string `json:"context,omitempty" jsonschema:"NATS context name"`
	Name    string `json:"name" jsonschema:"stream name to purge"`
	Subject string `json:"subject,omitempty" jsonschema:"optional subject filter to purge"`
	Confirm bool   `json:"confirm" jsonschema:"must be true to confirm purge"`
}

type StreamSealInput struct {
	Context string `json:"context,omitempty" jsonschema:"NATS context name"`
	Name    string `json:"name" jsonschema:"stream name to seal"`
	Confirm bool   `json:"confirm" jsonschema:"must be true to confirm seal"`
}

func registerStreamWriteTools(srv *mcp.Server, d *Domain) {
	mcp.AddTool(srv, &mcp.Tool{
		Name:        "js_stream_create",
		Description: "Create a new JetStream stream with the specified configuration. Use dry_run=true to validate without creating.",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input StreamCreateInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "js_stream_create", policy.OpWrite); err != nil {
			return nil, nil, err
		}

		cfg := jetstream.StreamConfig{
			Name:     input.Name,
			Subjects: input.Subjects,
			Replicas: 1,
		}
		if input.Description != "" {
			cfg.Description = input.Description
		}
		if input.Replicas > 0 {
			cfg.Replicas = input.Replicas
		}
		switch input.Storage {
		case "memory":
			cfg.Storage = jetstream.MemoryStorage
		default:
			cfg.Storage = jetstream.FileStorage
		}
		switch input.Retention {
		case "interest":
			cfg.Retention = jetstream.InterestPolicy
		case "workqueue":
			cfg.Retention = jetstream.WorkQueuePolicy
		default:
			cfg.Retention = jetstream.LimitsPolicy
		}
		if input.MaxAge != "" {
			d, err := time.ParseDuration(input.MaxAge)
			if err != nil {
				return nil, nil, errors.Newf(errors.ValidationFailed, "invalid max_age: %v", err)
			}
			cfg.MaxAge = d
		}
		if input.MaxBytes > 0 {
			cfg.MaxBytes = input.MaxBytes
		}
		if input.MaxMsgs > 0 {
			cfg.MaxMsgs = input.MaxMsgs
		}

		if input.DryRun {
			return nil, map[string]any{"dry_run": true, "config": streamConfigToType(&cfg), "valid": true}, nil
		}

		js, err := d.connMgr.GetJetStream(input.Context)
		if err != nil {
			return nil, nil, err
		}

		stream, err := js.CreateStream(ctx, cfg)
		if err != nil {
			return nil, nil, errors.Newf(errors.InternalError, "creating stream: %v", err)
		}

		info, err := stream.Info(ctx)
		if err != nil {
			return nil, nil, errors.Newf(errors.InternalError, "getting stream info: %v", err)
		}

		summary := streamInfoToSummary(info)
		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "js_stream_create", Target: input.Name, Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, summary, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "js_stream_update",
		Description: "Update an existing JetStream stream configuration. Use dry_run=true to preview changes.",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input StreamUpdateInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "js_stream_update", policy.OpWrite); err != nil {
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

		cfg := info.Config
		if input.Description != "" {
			cfg.Description = input.Description
		}
		if len(input.Subjects) > 0 {
			cfg.Subjects = input.Subjects
		}
		if input.MaxAge != "" {
			dur, err := time.ParseDuration(input.MaxAge)
			if err != nil {
				return nil, nil, errors.Newf(errors.ValidationFailed, "invalid max_age: %v", err)
			}
			cfg.MaxAge = dur
		}
		if input.MaxBytes > 0 {
			cfg.MaxBytes = input.MaxBytes
		}
		if input.MaxMsgs > 0 {
			cfg.MaxMsgs = input.MaxMsgs
		}

		if input.DryRun {
			oldCfg := streamConfigToType(&info.Config)
			newCfg := streamConfigToType(&cfg)
			return nil, map[string]any{"dry_run": true, "old_config": oldCfg, "new_config": newCfg}, nil
		}

		updated, err := js.UpdateStream(ctx, cfg)
		if err != nil {
			return nil, nil, errors.Newf(errors.InternalError, "updating stream: %v", err)
		}

		updatedInfo, _ := updated.Info(ctx)
		summary := streamInfoToSummary(updatedInfo)
		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "js_stream_update", Target: input.Name, Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, summary, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "js_stream_delete",
		Description: "Delete a JetStream stream. Requires confirm=true. This is a destructive operation.",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input StreamDeleteInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "js_stream_delete", policy.OpDestructive); err != nil {
			return nil, nil, err
		}
		if !input.Confirm {
			return nil, nil, errors.New(errors.DestructiveApprovalRequired, "set confirm=true to delete stream "+input.Name)
		}

		js, err := d.connMgr.GetJetStream(input.Context)
		if err != nil {
			return nil, nil, err
		}

		if err := js.DeleteStream(ctx, input.Name); err != nil {
			return nil, nil, errors.Newf(errors.InternalError, "deleting stream: %v", err)
		}

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "js_stream_delete", Target: input.Name, Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, map[string]any{"deleted": input.Name, "status": "ok"}, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "js_stream_purge",
		Description: "Purge all messages from a JetStream stream. Requires confirm=true. Optionally filter by subject.",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input StreamPurgeInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "js_stream_purge", policy.OpDestructive); err != nil {
			return nil, nil, err
		}
		if !input.Confirm {
			return nil, nil, errors.New(errors.DestructiveApprovalRequired, "set confirm=true to purge stream "+input.Name)
		}

		js, err := d.connMgr.GetJetStream(input.Context)
		if err != nil {
			return nil, nil, err
		}

		stream, err := js.Stream(ctx, input.Name)
		if err != nil {
			return nil, nil, errors.Newf(errors.ResourceNotFound, "stream %q not found: %v", input.Name, err)
		}

		var purgeErr error
		if input.Subject != "" {
			purgeErr = stream.Purge(ctx, jetstream.WithPurgeSubject(input.Subject))
		} else {
			purgeErr = stream.Purge(ctx)
		}
		if purgeErr != nil {
			return nil, nil, errors.Newf(errors.InternalError, "purging stream: %v", purgeErr)
		}

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "js_stream_purge", Target: input.Name, Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, map[string]any{"purged": input.Name, "subject": input.Subject, "status": "ok"}, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "js_stream_seal",
		Description: "Seal a JetStream stream, making it read-only. Requires confirm=true.",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input StreamSealInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "js_stream_seal", policy.OpDestructive); err != nil {
			return nil, nil, err
		}
		if !input.Confirm {
			return nil, nil, errors.New(errors.DestructiveApprovalRequired, "set confirm=true to seal stream "+input.Name)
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

		cfg := info.Config
		cfg.Sealed = true
		_, err = js.UpdateStream(ctx, cfg)
		if err != nil {
			return nil, nil, errors.Newf(errors.InternalError, "sealing stream: %v", err)
		}

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "js_stream_seal", Target: input.Name, Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, map[string]any{"sealed": input.Name, "status": "ok"}, nil
	})
}
