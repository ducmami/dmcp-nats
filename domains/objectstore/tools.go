package objectstore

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
	d.registerReadTools(srv)
	d.registerWriteTools(srv)
	d.registerResources(srv)
}

type BucketListInput struct {
	Context string `json:"context,omitempty" jsonschema:"NATS context name"`
}
type BucketGetInput struct {
	Context string `json:"context,omitempty" jsonschema:"NATS context name"`
	Bucket  string `json:"bucket" jsonschema:"object store bucket name"`
}
type ObjGetMetaInput struct {
	Context string `json:"context,omitempty" jsonschema:"NATS context name"`
	Bucket  string `json:"bucket" jsonschema:"object store bucket name"`
	Name    string `json:"name" jsonschema:"object name"`
}
type BucketCreateInput struct {
	Context      string `json:"context,omitempty" jsonschema:"NATS context name"`
	Bucket       string `json:"bucket" jsonschema:"bucket name"`
	Description  string `json:"description,omitempty" jsonschema:"bucket description"`
	TTL          string `json:"ttl,omitempty" jsonschema:"object TTL duration"`
	Storage      string `json:"storage,omitempty" jsonschema:"file or memory"`
	Replicas     int    `json:"replicas,omitempty" jsonschema:"number of replicas"`
	MaxChunkSize int32  `json:"max_chunk_size,omitempty" jsonschema:"max chunk size in bytes"`
	MaxBytes     int64  `json:"max_bytes,omitempty" jsonschema:"max total bytes"`
}
type BucketDeleteInput struct {
	Context string `json:"context,omitempty" jsonschema:"NATS context name"`
	Bucket  string `json:"bucket" jsonschema:"bucket name to delete"`
	Confirm bool   `json:"confirm" jsonschema:"must be true to confirm deletion"`
}
type ObjDeleteInput struct {
	Context string `json:"context,omitempty" jsonschema:"NATS context name"`
	Bucket  string `json:"bucket" jsonschema:"object store bucket name"`
	Name    string `json:"name" jsonschema:"object name to delete"`
	Confirm bool   `json:"confirm" jsonschema:"must be true to confirm deletion"`
}

func (d *Domain) registerReadTools(srv *mcp.Server) {
	mcp.AddTool(srv, &mcp.Tool{
		Name:        "obj_bucket_list",
		Description: "List all Object Store buckets with summary info",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input BucketListInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "obj_bucket_list", policy.OpRead); err != nil {
			return nil, nil, err
		}

		js, err := d.connMgr.GetJetStream(input.Context)
		if err != nil {
			return nil, nil, err
		}

		var buckets []types.ObjectBucketSummary
		lister := js.ObjectStores(ctx)
		for status := range lister.Status() {
			buckets = append(buckets, objStatusToSummary(status))
		}
		if lister.Error() != nil {
			return nil, nil, errors.Newf(errors.InternalError, "listing object stores: %v", lister.Error())
		}

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "obj_bucket_list", Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, map[string]any{"buckets": buckets, "total": len(buckets)}, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "obj_bucket_get",
		Description: "Get detailed status of an Object Store bucket",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input BucketGetInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "obj_bucket_get", policy.OpRead); err != nil {
			return nil, nil, err
		}

		obs, err := d.connMgr.GetObjectStore(input.Context, input.Bucket)
		if err != nil {
			return nil, nil, err
		}

		status, err := obs.Status(ctx)
		if err != nil {
			return nil, nil, errors.Newf(errors.InternalError, "getting object store status: %v", err)
		}

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "obj_bucket_get", Target: input.Bucket, Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, objStatusToSummary(status), nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "obj_get_meta",
		Description: "Get metadata of an object in an Object Store bucket (name, size, chunks, digest)",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input ObjGetMetaInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "obj_get_meta", policy.OpRead); err != nil {
			return nil, nil, err
		}

		obs, err := d.connMgr.GetObjectStore(input.Context, input.Bucket)
		if err != nil {
			return nil, nil, err
		}

		info, err := obs.GetInfo(ctx, input.Name)
		if err != nil {
			return nil, nil, errors.Newf(errors.ResourceNotFound, "object %q not found: %v", input.Name, err)
		}

		meta := objInfoToMeta(input.Bucket, info)
		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "obj_get_meta", Target: input.Bucket + "/" + input.Name, Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, meta, nil
	})
}

func (d *Domain) registerWriteTools(srv *mcp.Server) {
	mcp.AddTool(srv, &mcp.Tool{
		Name:        "obj_bucket_create",
		Description: "Create a new Object Store bucket",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input BucketCreateInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "obj_bucket_create", policy.OpWrite); err != nil {
			return nil, nil, err
		}

		cfg := jetstream.ObjectStoreConfig{
			Bucket:   input.Bucket,
			Replicas: 1,
		}
		if input.Description != "" {
			cfg.Description = input.Description
		}
		if input.TTL != "" {
			ttl, err := time.ParseDuration(input.TTL)
			if err != nil {
				return nil, nil, errors.Newf(errors.ValidationFailed, "invalid TTL: %v", err)
			}
			cfg.TTL = ttl
		}
		if input.Storage == "memory" {
			cfg.Storage = jetstream.MemoryStorage
		}
		if input.Replicas > 0 {
			cfg.Replicas = input.Replicas
		}
		if input.MaxBytes > 0 {
			cfg.MaxBytes = input.MaxBytes
		}

		js, err := d.connMgr.GetJetStream(input.Context)
		if err != nil {
			return nil, nil, err
		}

		obs, err := js.CreateObjectStore(ctx, cfg)
		if err != nil {
			return nil, nil, errors.Newf(errors.InternalError, "creating object store: %v", err)
		}

		status, _ := obs.Status(ctx)
		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "obj_bucket_create", Target: input.Bucket, Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, objStatusToSummary(status), nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "obj_bucket_delete",
		Description: "Delete an Object Store bucket. Requires confirm=true.",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input BucketDeleteInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "obj_bucket_delete", policy.OpDestructive); err != nil {
			return nil, nil, err
		}
		if !input.Confirm {
			return nil, nil, errors.New(errors.DestructiveApprovalRequired, "set confirm=true to delete object store bucket "+input.Bucket)
		}

		js, err := d.connMgr.GetJetStream(input.Context)
		if err != nil {
			return nil, nil, err
		}

		if err := js.DeleteObjectStore(ctx, input.Bucket); err != nil {
			return nil, nil, errors.Newf(errors.InternalError, "deleting object store: %v", err)
		}

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "obj_bucket_delete", Target: input.Bucket, Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, map[string]any{"deleted": input.Bucket, "status": "ok"}, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "obj_delete",
		Description: "Delete an object from an Object Store bucket. Requires confirm=true.",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input ObjDeleteInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "obj_delete", policy.OpDestructive); err != nil {
			return nil, nil, err
		}
		if !input.Confirm {
			return nil, nil, errors.New(errors.DestructiveApprovalRequired, "set confirm=true to delete object "+input.Name)
		}

		obs, err := d.connMgr.GetObjectStore(input.Context, input.Bucket)
		if err != nil {
			return nil, nil, err
		}

		if err := obs.Delete(ctx, input.Name); err != nil {
			return nil, nil, errors.Newf(errors.InternalError, "deleting object: %v", err)
		}

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "obj_delete", Target: input.Bucket + "/" + input.Name, Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, map[string]any{"bucket": input.Bucket, "deleted": input.Name, "status": "ok"}, nil
	})
}

func objStatusToSummary(status jetstream.ObjectStoreStatus) types.ObjectBucketSummary {
	return types.ObjectBucketSummary{
		Bucket:      status.Bucket(),
		Description: status.Description(),
		TTL:         int64(status.TTL()),
		Sealed:      status.Sealed(),
		Size:        status.Size(),
		Replicas:    status.Replicas(),
		StreamName:  status.BackingStore(),
	}
}

func objInfoToMeta(bucket string, info *jetstream.ObjectInfo) types.ObjectMeta {
	m := types.ObjectMeta{
		Bucket:      bucket,
		Name:        info.Name,
		Description: info.Description,
		Size:        info.Size,
		Chunks:      info.Chunks,
		ModTime:     info.ModTime,
		Deleted:     info.Deleted,
	}
	if info.Digest != "" {
		m.Digest = info.Digest
	}
	if info.Headers != nil {
		m.Headers = map[string][]string(info.Headers)
	}
	return m
}
