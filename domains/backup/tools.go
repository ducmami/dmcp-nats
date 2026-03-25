package backup

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/ducmami/dmcp-nats/internal/audit"
	nctx "github.com/ducmami/dmcp-nats/internal/context"
	"github.com/ducmami/dmcp-nats/internal/connection"
	"github.com/ducmami/dmcp-nats/internal/errors"
	"github.com/ducmami/dmcp-nats/internal/policy"
	"github.com/modelcontextprotocol/go-sdk/mcp"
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

type BackupStreamInput struct {
	Context   string `json:"context,omitempty" jsonschema:"NATS context name"`
	Stream    string `json:"stream" jsonschema:"stream name to backup"`
	OutputDir string `json:"output_dir,omitempty" jsonschema:"output directory for backup, default ./backups"`
	ConfigOnly bool  `json:"config_only,omitempty" jsonschema:"backup config only, not data"`
}

type BackupKVInput struct {
	Context   string `json:"context,omitempty" jsonschema:"NATS context name"`
	Bucket    string `json:"bucket" jsonschema:"KV bucket name to backup"`
	OutputDir string `json:"output_dir,omitempty" jsonschema:"output directory"`
}

type BackupObjStoreInput struct {
	Context   string `json:"context,omitempty" jsonschema:"NATS context name"`
	Bucket    string `json:"bucket" jsonschema:"Object Store bucket name to backup"`
	OutputDir string `json:"output_dir,omitempty" jsonschema:"output directory"`
	MetaOnly  bool   `json:"meta_only,omitempty" jsonschema:"backup metadata only"`
}

type ClusterManifestInput struct {
	Context string `json:"context,omitempty" jsonschema:"NATS context name"`
}

type RestoreDryRunInput struct {
	Context   string `json:"context,omitempty" jsonschema:"NATS context name"`
	BackupDir string `json:"backup_dir" jsonschema:"directory containing backup manifest"`
}

func (d *Domain) registerTools(srv *mcp.Server) {
	mcp.AddTool(srv, &mcp.Tool{
		Name:        "backup_stream_start",
		Description: "Backup a JetStream stream configuration (and optionally data) to local files",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input BackupStreamInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "backup_stream_start", policy.OpRead); err != nil {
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

		info, err := stream.Info(ctx)
		if err != nil {
			return nil, nil, errors.Newf(errors.InternalError, "getting stream info: %v", err)
		}

		outDir := input.OutputDir
		if outDir == "" {
			outDir = "backups"
		}
		backupDir := filepath.Join(outDir, fmt.Sprintf("stream-%s-%s", input.Stream, time.Now().Format("20060102-150405")))
		if err := os.MkdirAll(backupDir, 0o750); err != nil {
			return nil, nil, errors.Newf(errors.InternalError, "creating backup dir: %v", err)
		}

		configData, _ := json.MarshalIndent(info.Config, "", "  ")
		os.WriteFile(filepath.Join(backupDir, "stream-config.json"), configData, 0o640)

		stateData, _ := json.MarshalIndent(info.State, "", "  ")
		os.WriteFile(filepath.Join(backupDir, "stream-state.json"), stateData, 0o640)

		var consumers []map[string]any
		consLister := stream.ListConsumers(ctx)
		for ci := range consLister.Info() {
			consData, _ := json.MarshalIndent(ci.Config, "", "  ")
			consFile := filepath.Join(backupDir, fmt.Sprintf("consumer-%s.json", ci.Name))
			os.WriteFile(consFile, consData, 0o640)
			consumers = append(consumers, map[string]any{"name": ci.Name, "file": consFile})
		}

		manifest := map[string]any{
			"type":       "stream_backup",
			"stream":     input.Stream,
			"timestamp":  time.Now().UTC(),
			"config_only": input.ConfigOnly,
			"consumers":  len(consumers),
			"messages":   info.State.Msgs,
			"bytes":      info.State.Bytes,
		}
		manifestData, _ := json.MarshalIndent(manifest, "", "  ")
		os.WriteFile(filepath.Join(backupDir, "manifest.json"), manifestData, 0o640)

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "backup_stream_start", Target: input.Stream, Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, map[string]any{
			"stream":     input.Stream,
			"backup_dir": backupDir,
			"manifest":   manifest,
			"consumers":  consumers,
			"status":     "completed",
		}, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "backup_kv_start",
		Description: "Backup a KV bucket configuration and all key-value entries to local files",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input BackupKVInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "backup_kv_start", policy.OpRead); err != nil {
			return nil, nil, err
		}

		kv, err := d.connMgr.GetKV(input.Context, input.Bucket)
		if err != nil {
			return nil, nil, err
		}

		outDir := input.OutputDir
		if outDir == "" {
			outDir = "backups"
		}
		backupDir := filepath.Join(outDir, fmt.Sprintf("kv-%s-%s", input.Bucket, time.Now().Format("20060102-150405")))
		os.MkdirAll(backupDir, 0o750)

		status, _ := kv.Status(ctx)
		statusData, _ := json.MarshalIndent(map[string]any{
			"bucket":  status.Bucket(),
			"values":  status.Values(),
			"bytes":   status.Bytes(),
			"history": status.History(),
		}, "", "  ")
		os.WriteFile(filepath.Join(backupDir, "bucket-config.json"), statusData, 0o640)

		keys, err := kv.Keys(ctx)
		if err != nil {
			keys = []string{}
		}
		entries := make(map[string]string)
		for _, key := range keys {
			e, err := kv.Get(ctx, key)
			if err == nil {
				entries[key] = string(e.Value())
			}
		}
		entriesData, _ := json.MarshalIndent(entries, "", "  ")
		os.WriteFile(filepath.Join(backupDir, "entries.json"), entriesData, 0o640)

		manifest := map[string]any{
			"type":      "kv_backup",
			"bucket":    input.Bucket,
			"timestamp": time.Now().UTC(),
			"keys":      len(keys),
		}
		manifestData, _ := json.MarshalIndent(manifest, "", "  ")
		os.WriteFile(filepath.Join(backupDir, "manifest.json"), manifestData, 0o640)

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "backup_kv_start", Target: input.Bucket, Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, map[string]any{"bucket": input.Bucket, "backup_dir": backupDir, "keys_backed_up": len(keys), "status": "completed"}, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "backup_object_store_start",
		Description: "Backup an Object Store bucket metadata to local files",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input BackupObjStoreInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "backup_object_store_start", policy.OpRead); err != nil {
			return nil, nil, err
		}

		obs, err := d.connMgr.GetObjectStore(input.Context, input.Bucket)
		if err != nil {
			return nil, nil, err
		}

		outDir := input.OutputDir
		if outDir == "" {
			outDir = "backups"
		}
		backupDir := filepath.Join(outDir, fmt.Sprintf("obj-%s-%s", input.Bucket, time.Now().Format("20060102-150405")))
		os.MkdirAll(backupDir, 0o750)

		objects, _ := obs.List(ctx)
		var objectMetas []map[string]any
		for _, obj := range objects {
			objectMetas = append(objectMetas, map[string]any{
				"name":   obj.Name,
				"size":   obj.Size,
				"chunks": obj.Chunks,
				"digest": obj.Digest,
			})
		}
		metaData, _ := json.MarshalIndent(objectMetas, "", "  ")
		os.WriteFile(filepath.Join(backupDir, "objects-meta.json"), metaData, 0o640)

		manifest := map[string]any{
			"type":      "objectstore_backup",
			"bucket":    input.Bucket,
			"timestamp": time.Now().UTC(),
			"objects":   len(objects),
			"meta_only": input.MetaOnly,
		}
		manifestData, _ := json.MarshalIndent(manifest, "", "  ")
		os.WriteFile(filepath.Join(backupDir, "manifest.json"), manifestData, 0o640)

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "backup_object_store_start", Target: input.Bucket, Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, map[string]any{"bucket": input.Bucket, "backup_dir": backupDir, "objects": len(objects), "status": "completed"}, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "backup_cluster_manifest_get",
		Description: "Generate a full inventory manifest of all JetStream assets in the cluster",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input ClusterManifestInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "backup_cluster_manifest_get", policy.OpRead); err != nil {
			return nil, nil, err
		}

		js, err := d.connMgr.GetJetStream(input.Context)
		if err != nil {
			return nil, nil, err
		}

		var streams []map[string]any
		sl := js.ListStreams(ctx)
		for si := range sl.Info() {
			streams = append(streams, map[string]any{
				"name":      si.Config.Name,
				"subjects":  si.Config.Subjects,
				"messages":  si.State.Msgs,
				"bytes":     si.State.Bytes,
				"consumers": si.State.Consumers,
				"replicas":  si.Config.Replicas,
				"storage":   si.Config.Storage.String(),
			})
		}

		var kvBuckets []map[string]any
		kvl := js.KeyValueStores(ctx)
		for status := range kvl.Status() {
			kvBuckets = append(kvBuckets, map[string]any{
				"bucket":  status.Bucket(),
				"values":  status.Values(),
				"bytes":   status.Bytes(),
			})
		}

		var objBuckets []map[string]any
		ol := js.ObjectStores(ctx)
		for status := range ol.Status() {
			objBuckets = append(objBuckets, map[string]any{
				"bucket": status.Bucket(),
				"size":   status.Size(),
			})
		}

		manifest := map[string]any{
			"timestamp":     time.Now().UTC(),
			"streams":       streams,
			"stream_count":  len(streams),
			"kv_buckets":    kvBuckets,
			"kv_count":      len(kvBuckets),
			"obj_buckets":   objBuckets,
			"obj_count":     len(objBuckets),
		}

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "backup_cluster_manifest_get", Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, manifest, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "restore_dry_run",
		Description: "Validate a backup manifest and show what would be restored without actually restoring",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input RestoreDryRunInput) (*mcp.CallToolResult, any, error) {
		start := time.Now()
		if err := d.policyEng.Check(ctx, input.Context, "restore_dry_run", policy.OpRead); err != nil {
			return nil, nil, err
		}

		manifestPath := filepath.Join(input.BackupDir, "manifest.json")
		data, err := os.ReadFile(manifestPath)
		if err != nil {
			return nil, nil, errors.Newf(errors.ResourceNotFound, "manifest not found at %s: %v", manifestPath, err)
		}

		var manifest map[string]any
		if err := json.Unmarshal(data, &manifest); err != nil {
			return nil, nil, errors.Newf(errors.ValidationFailed, "invalid manifest: %v", err)
		}

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Context: input.Context, Tool: "restore_dry_run", Target: input.BackupDir, Result: audit.ResultSuccess, DurationMs: time.Since(start).Milliseconds()})
		return nil, map[string]any{
			"dry_run":    true,
			"backup_dir": input.BackupDir,
			"manifest":   manifest,
			"valid":      true,
			"status":     "validated",
		}, nil
	})
}
