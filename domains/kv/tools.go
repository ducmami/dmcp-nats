package kv

import (
	"context"
	"encoding/base64"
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
	d.registerReadTools(srv)
	d.registerWriteTools(srv)
	d.registerResources(srv)
}

type BucketListInput struct {
	Context string `json:"context,omitempty" jsonschema:"NATS context name, uses active if empty"`
}

type BucketGetInput struct {
	Context string `json:"context,omitempty" jsonschema:"NATS context name"`
	Bucket  string `json:"bucket" jsonschema:"KV bucket name"`
}

type KeyGetInput struct {
	Context  string `json:"context,omitempty" jsonschema:"NATS context name"`
	Bucket   string `json:"bucket" jsonschema:"KV bucket name"`
	Key      string `json:"key" jsonschema:"key name"`
	Revision uint64 `json:"revision,omitempty" jsonschema:"specific revision to get"`
}

type KeyHistoryInput struct {
	Context string `json:"context,omitempty" jsonschema:"NATS context name"`
	Bucket  string `json:"bucket" jsonschema:"KV bucket name"`
	Key     string `json:"key" jsonschema:"key name"`
}

type BucketCreateInput struct {
	Context      string `json:"context,omitempty" jsonschema:"NATS context name"`
	Bucket       string `json:"bucket" jsonschema:"bucket name"`
	Description  string `json:"description,omitempty" jsonschema:"bucket description"`
	History      int64  `json:"history,omitempty" jsonschema:"max history per key, default 1"`
	TTL          string `json:"ttl,omitempty" jsonschema:"key TTL duration, e.g. 24h"`
	MaxValueSize int32  `json:"max_value_size,omitempty" jsonschema:"max value size in bytes"`
	MaxBytes     int64  `json:"max_bytes,omitempty" jsonschema:"max total bytes"`
	Storage      string `json:"storage,omitempty" jsonschema:"file or memory, default file"`
	Replicas     int    `json:"replicas,omitempty" jsonschema:"number of replicas, default 1"`
}

type BucketDeleteInput struct {
	Context string `json:"context,omitempty" jsonschema:"NATS context name"`
	Bucket  string `json:"bucket" jsonschema:"bucket name to delete"`
	Confirm bool   `json:"confirm" jsonschema:"must be true to confirm deletion"`
}

type KeyPutInput struct {
	Context  string `json:"context,omitempty" jsonschema:"NATS context name"`
	Bucket   string `json:"bucket" jsonschema:"KV bucket name"`
	Key      string `json:"key" jsonschema:"key name"`
	Value    string `json:"value" jsonschema:"value to store"`
	Revision uint64 `json:"revision,omitempty" jsonschema:"expected revision for CAS update"`
}

type KeyDeleteInput struct {
	Context string `json:"context,omitempty" jsonschema:"NATS context name"`
	Bucket  string `json:"bucket" jsonschema:"KV bucket name"`
	Key     string `json:"key" jsonschema:"key name to delete"`
}

type KeyPurgeInput struct {
	Context string `json:"context,omitempty" jsonschema:"NATS context name"`
	Bucket  string `json:"bucket" jsonschema:"KV bucket name"`
	Key     string `json:"key" jsonschema:"key name to purge (remove all revisions)"`
	Confirm bool   `json:"confirm" jsonschema:"must be true to confirm purge"`
}

func (d *Domain) registerReadTools(srv *mcp.Server) {
	mcp.AddTool(srv, &mcp.Tool{
		Name:        "kv_bucket_list",
		Description: "List all KV buckets with summary info including value count, bytes, history depth",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input BucketListInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "kv_bucket_list", policy.OpRead); err != nil {
			return nil, nil, err
		}

		js, err := d.connMgr.GetJetStream(input.Context)
		if err != nil {
			return nil, nil, err
		}

		var buckets []types.KVBucketSummary
		kvsLister := js.KeyValueStores(ctx)
		for status := range kvsLister.Status() {
			buckets = append(buckets, kvStatusToSummary(status))
		}
		if kvsLister.Error() != nil {
			return nil, nil, errors.Newf(errors.InternalError, "listing KV buckets: %v", kvsLister.Error())
		}

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "kv_bucket_list", Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, map[string]any{"buckets": buckets, "total": len(buckets)}, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "kv_bucket_get",
		Description: "Get detailed status of a KV bucket including config, value count, and storage info",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input BucketGetInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "kv_bucket_get", policy.OpRead); err != nil {
			return nil, nil, err
		}

		kv, err := d.connMgr.GetKV(input.Context, input.Bucket)
		if err != nil {
			return nil, nil, err
		}

		status, err := kv.Status(ctx)
		if err != nil {
			return nil, nil, errors.Newf(errors.InternalError, "getting KV status: %v", err)
		}

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "kv_bucket_get", Target: input.Bucket, Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, kvStatusToSummary(status), nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "kv_key_get",
		Description: "Get a key-value entry from a KV bucket, optionally at a specific revision",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input KeyGetInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "kv_key_get", policy.OpRead); err != nil {
			return nil, nil, err
		}

		kv, err := d.connMgr.GetKV(input.Context, input.Bucket)
		if err != nil {
			return nil, nil, err
		}

		var entry jetstream.KeyValueEntry
		if input.Revision > 0 {
			entry, err = kv.GetRevision(ctx, input.Key, input.Revision)
		} else {
			entry, err = kv.Get(ctx, input.Key)
		}
		if err != nil {
			return nil, nil, errors.Newf(errors.ResourceNotFound, "key %q not found: %v", input.Key, err)
		}

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "kv_key_get", Target: input.Bucket + "/" + input.Key, Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, kvEntryToType(input.Bucket, entry), nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "kv_key_history",
		Description: "Get the revision history of a key in a KV bucket",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input KeyHistoryInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "kv_key_history", policy.OpRead); err != nil {
			return nil, nil, err
		}

		kv, err := d.connMgr.GetKV(input.Context, input.Bucket)
		if err != nil {
			return nil, nil, err
		}

		history, err := kv.History(ctx, input.Key)
		if err != nil {
			return nil, nil, errors.Newf(errors.ResourceNotFound, "key %q history not found: %v", input.Key, err)
		}

		var entries []types.KVEntry
		for _, e := range history {
			entries = append(entries, kvEntryToType(input.Bucket, e))
		}

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "kv_key_history", Target: input.Bucket + "/" + input.Key, Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, map[string]any{"bucket": input.Bucket, "key": input.Key, "entries": entries, "total": len(entries)}, nil
	})
}

func (d *Domain) registerWriteTools(srv *mcp.Server) {
	mcp.AddTool(srv, &mcp.Tool{
		Name:        "kv_bucket_create",
		Description: "Create a new KV bucket with specified configuration",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input BucketCreateInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "kv_bucket_create", policy.OpWrite); err != nil {
			return nil, nil, err
		}

		cfg := jetstream.KeyValueConfig{
			Bucket:   input.Bucket,
			History:  1,
			Replicas: 1,
		}
		if input.Description != "" {
			cfg.Description = input.Description
		}
		if input.History > 0 {
			cfg.History = uint8(input.History)
		}
		if input.TTL != "" {
			ttl, err := time.ParseDuration(input.TTL)
			if err != nil {
				return nil, nil, errors.Newf(errors.ValidationFailed, "invalid TTL: %v", err)
			}
			cfg.TTL = ttl
		}
		if input.MaxValueSize > 0 {
			cfg.MaxValueSize = input.MaxValueSize
		}
		if input.MaxBytes > 0 {
			cfg.MaxBytes = input.MaxBytes
		}
		if input.Storage == "memory" {
			cfg.Storage = jetstream.MemoryStorage
		}
		if input.Replicas > 0 {
			cfg.Replicas = input.Replicas
		}

		js, err := d.connMgr.GetJetStream(input.Context)
		if err != nil {
			return nil, nil, err
		}

		kv, err := js.CreateKeyValue(ctx, cfg)
		if err != nil {
			return nil, nil, errors.Newf(errors.InternalError, "creating KV bucket: %v", err)
		}

		status, _ := kv.Status(ctx)
		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "kv_bucket_create", Target: input.Bucket, Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, kvStatusToSummary(status), nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "kv_bucket_delete",
		Description: "Delete a KV bucket. Requires confirm=true. This is destructive.",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input BucketDeleteInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "kv_bucket_delete", policy.OpDestructive); err != nil {
			return nil, nil, err
		}
		if !input.Confirm {
			return nil, nil, errors.New(errors.DestructiveApprovalRequired, "set confirm=true to delete KV bucket "+input.Bucket)
		}

		js, err := d.connMgr.GetJetStream(input.Context)
		if err != nil {
			return nil, nil, err
		}

		if err := js.DeleteKeyValue(ctx, input.Bucket); err != nil {
			return nil, nil, errors.Newf(errors.InternalError, "deleting KV bucket: %v", err)
		}

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "kv_bucket_delete", Target: input.Bucket, Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, map[string]any{"deleted": input.Bucket, "status": "ok"}, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "kv_key_put",
		Description: "Put a key-value entry. If revision is set, performs a CAS (compare-and-swap) update.",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input KeyPutInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "kv_key_put", policy.OpWrite); err != nil {
			return nil, nil, err
		}

		kv, err := d.connMgr.GetKV(input.Context, input.Bucket)
		if err != nil {
			return nil, nil, err
		}

		var rev uint64
		if input.Revision > 0 {
			rev, err = kv.Update(ctx, input.Key, []byte(input.Value), input.Revision)
		} else {
			rev, err = kv.Put(ctx, input.Key, []byte(input.Value))
		}
		if err != nil {
			return nil, nil, errors.Newf(errors.InternalError, "putting key: %v", err)
		}

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "kv_key_put", Target: input.Bucket + "/" + input.Key, Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, map[string]any{"bucket": input.Bucket, "key": input.Key, "revision": rev, "status": "ok"}, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "kv_key_delete",
		Description: "Soft-delete a key from a KV bucket (creates a delete marker)",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input KeyDeleteInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "kv_key_delete", policy.OpWrite); err != nil {
			return nil, nil, err
		}

		kv, err := d.connMgr.GetKV(input.Context, input.Bucket)
		if err != nil {
			return nil, nil, err
		}

		if err := kv.Delete(ctx, input.Key); err != nil {
			return nil, nil, errors.Newf(errors.InternalError, "deleting key: %v", err)
		}

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "kv_key_delete", Target: input.Bucket + "/" + input.Key, Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, map[string]any{"bucket": input.Bucket, "key": input.Key, "status": "deleted"}, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "kv_key_purge",
		Description: "Purge all revisions of a key from a KV bucket. Requires confirm=true.",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input KeyPurgeInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "kv_key_purge", policy.OpDestructive); err != nil {
			return nil, nil, err
		}
		if !input.Confirm {
			return nil, nil, errors.New(errors.DestructiveApprovalRequired, "set confirm=true to purge key "+input.Key)
		}

		kv, err := d.connMgr.GetKV(input.Context, input.Bucket)
		if err != nil {
			return nil, nil, err
		}

		if err := kv.Purge(ctx, input.Key); err != nil {
			return nil, nil, errors.Newf(errors.InternalError, "purging key: %v", err)
		}

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "kv_key_purge", Target: input.Bucket + "/" + input.Key, Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, map[string]any{"bucket": input.Bucket, "key": input.Key, "status": "purged"}, nil
	})
}

func kvStatusToSummary(status jetstream.KeyValueStatus) types.KVBucketSummary {
	return types.KVBucketSummary{
		Bucket:       status.Bucket(),
		Values:       status.Values(),
		Bytes:        status.Bytes(),
		History:      status.History(),
		TTL:          int64(status.TTL()),
		StreamName:   status.BackingStore(),
		IsCompressed: status.IsCompressed(),
	}
}

func kvEntryToType(bucket string, e jetstream.KeyValueEntry) types.KVEntry {
	val := string(e.Value())
	if !isUTF8(e.Value()) {
		val = base64.StdEncoding.EncodeToString(e.Value())
	}
	return types.KVEntry{
		Bucket:    bucket,
		Key:       e.Key(),
		Value:     val,
		Revision:  e.Revision(),
		Created:   e.Created(),
		Operation: e.Operation().String(),
		Delta:     e.Delta(),
	}
}

func isUTF8(data []byte) bool {
	for _, b := range data {
		if b < 0x20 && b != '\n' && b != '\r' && b != '\t' {
			return false
		}
	}
	return true
}
