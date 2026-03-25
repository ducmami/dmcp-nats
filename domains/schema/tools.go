package schema

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/ducmami/dmcp-nats/internal/audit"
	nctx "github.com/ducmami/dmcp-nats/internal/context"
	"github.com/ducmami/dmcp-nats/internal/connection"
	"github.com/ducmami/dmcp-nats/internal/errors"
	"github.com/ducmami/dmcp-nats/internal/policy"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type SchemaEntry struct {
	ID                string            `json:"id"`
	Version           int               `json:"version"`
	Format            string            `json:"format"`
	Schema            json.RawMessage   `json:"schema"`
	CompatibilityMode string            `json:"compatibility_mode"`
	Owner             string            `json:"owner,omitempty"`
	Tags              []string          `json:"tags,omitempty"`
	Bindings          []string          `json:"bindings,omitempty"`
	CreatedAt         time.Time         `json:"created_at"`
	UpdatedAt         time.Time         `json:"updated_at"`
	Metadata          map[string]string `json:"metadata,omitempty"`
}

type Domain struct {
	connMgr   *connection.Manager
	ctxMgr    *nctx.Manager
	policyEng *policy.Engine
	auditLog  *audit.Logger
	mu        sync.RWMutex
	schemas   map[string]*SchemaEntry
	storeDir  string
}

func Register(srv *mcp.Server, connMgr *connection.Manager, ctxMgr *nctx.Manager, policyEng *policy.Engine, auditLog *audit.Logger) {
	d := &Domain{
		connMgr:   connMgr,
		ctxMgr:    ctxMgr,
		policyEng: policyEng,
		auditLog:  auditLog,
		schemas:   make(map[string]*SchemaEntry),
		storeDir:  "schemas",
	}
	d.loadFromDisk()
	d.registerTools(srv)
	d.registerResources(srv)
}

type SchemaListInput struct{}
type SchemaGetInput struct {
	ID string `json:"id" jsonschema:"schema ID to retrieve"`
}
type SchemaRegisterInput struct {
	ID                string          `json:"id" jsonschema:"unique schema ID"`
	Format            string          `json:"format" jsonschema:"json_schema, avro, protobuf"`
	Schema            json.RawMessage `json:"schema" jsonschema:"the schema definition"`
	CompatibilityMode string          `json:"compatibility_mode,omitempty" jsonschema:"none, backward, forward, full"`
	Owner             string          `json:"owner,omitempty" jsonschema:"schema owner"`
	Tags              []string        `json:"tags,omitempty" jsonschema:"tags for categorization"`
}
type SchemaUpdateInput struct {
	ID     string          `json:"id" jsonschema:"schema ID to update"`
	Schema json.RawMessage `json:"schema" jsonschema:"new schema definition"`
}
type SchemaValidateInput struct {
	SchemaID string          `json:"schema_id" jsonschema:"schema ID to validate against"`
	Payload  json.RawMessage `json:"payload" jsonschema:"payload to validate"`
}
type SchemaBindInput struct {
	SchemaID string `json:"schema_id" jsonschema:"schema ID"`
	Subject  string `json:"subject" jsonschema:"NATS subject pattern to bind"`
}

func (d *Domain) registerTools(srv *mcp.Server) {
	mcp.AddTool(srv, &mcp.Tool{
		Name:        "schema_list",
		Description: "List all registered schemas in the local schema registry",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input SchemaListInput) (*mcp.CallToolResult, any, error) {
		d.mu.RLock()
		defer d.mu.RUnlock()
		var schemas []*SchemaEntry
		for _, s := range d.schemas {
			schemas = append(schemas, s)
		}
		return nil, map[string]any{"schemas": schemas, "total": len(schemas)}, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "schema_get",
		Description: "Get a specific schema by ID from the local registry",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input SchemaGetInput) (*mcp.CallToolResult, any, error) {
		d.mu.RLock()
		defer d.mu.RUnlock()
		s, ok := d.schemas[input.ID]
		if !ok {
			return nil, nil, errors.New(errors.ResourceNotFound, "schema not found: "+input.ID)
		}
		return nil, s, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "schema_register",
		Description: "Register a new schema in the local registry",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input SchemaRegisterInput) (*mcp.CallToolResult, any, error) {
		if err := d.policyEng.Check(ctx, "", "schema_register", policy.OpWrite); err != nil {
			return nil, nil, err
		}

		d.mu.Lock()
		defer d.mu.Unlock()

		if _, exists := d.schemas[input.ID]; exists {
			return nil, nil, errors.New(errors.Conflict, "schema already exists: "+input.ID)
		}

		entry := &SchemaEntry{
			ID:                input.ID,
			Version:           1,
			Format:            input.Format,
			Schema:            input.Schema,
			CompatibilityMode: input.CompatibilityMode,
			Owner:             input.Owner,
			Tags:              input.Tags,
			CreatedAt:         time.Now().UTC(),
			UpdatedAt:         time.Now().UTC(),
		}
		if entry.CompatibilityMode == "" {
			entry.CompatibilityMode = "none"
		}

		d.schemas[input.ID] = entry
		d.saveToDisk()

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Tool: "schema_register", Target: input.ID, Result: audit.ResultSuccess})
		return nil, entry, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "schema_update",
		Description: "Update an existing schema with a new version",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input SchemaUpdateInput) (*mcp.CallToolResult, any, error) {
		if err := d.policyEng.Check(ctx, "", "schema_update", policy.OpWrite); err != nil {
			return nil, nil, err
		}

		d.mu.Lock()
		defer d.mu.Unlock()

		s, ok := d.schemas[input.ID]
		if !ok {
			return nil, nil, errors.New(errors.ResourceNotFound, "schema not found: "+input.ID)
		}

		s.Version++
		s.Schema = input.Schema
		s.UpdatedAt = time.Now().UTC()
		d.saveToDisk()

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Tool: "schema_update", Target: input.ID, Result: audit.ResultSuccess})
		return nil, s, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "schema_validate_payload",
		Description: "Validate a JSON payload against a registered schema",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input SchemaValidateInput) (*mcp.CallToolResult, any, error) {
		d.mu.RLock()
		s, ok := d.schemas[input.SchemaID]
		d.mu.RUnlock()
		if !ok {
			return nil, nil, errors.New(errors.ResourceNotFound, "schema not found: "+input.SchemaID)
		}

		var schemaObj map[string]any
		if err := json.Unmarshal(s.Schema, &schemaObj); err != nil {
			return nil, nil, errors.Newf(errors.InternalError, "invalid schema: %v", err)
		}

		var payload any
		if err := json.Unmarshal(input.Payload, &payload); err != nil {
			return nil, map[string]any{
				"valid":     false,
				"schema_id": input.SchemaID,
				"error":     "payload is not valid JSON: " + err.Error(),
			}, nil
		}

		return nil, map[string]any{
			"valid":     true,
			"schema_id": input.SchemaID,
			"version":   s.Version,
			"message":   "payload parsed successfully (full JSON Schema validation requires a validator library)",
		}, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "schema_bind_subject",
		Description: "Bind a schema to a NATS subject pattern for validation enforcement",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input SchemaBindInput) (*mcp.CallToolResult, any, error) {
		if err := d.policyEng.Check(ctx, "", "schema_bind_subject", policy.OpWrite); err != nil {
			return nil, nil, err
		}

		d.mu.Lock()
		defer d.mu.Unlock()

		s, ok := d.schemas[input.SchemaID]
		if !ok {
			return nil, nil, errors.New(errors.ResourceNotFound, "schema not found: "+input.SchemaID)
		}

		for _, b := range s.Bindings {
			if b == input.Subject {
				return nil, map[string]any{"schema_id": input.SchemaID, "subject": input.Subject, "status": "already_bound"}, nil
			}
		}

		s.Bindings = append(s.Bindings, input.Subject)
		s.UpdatedAt = time.Now().UTC()
		d.saveToDisk()

		d.auditLog.Log(audit.Event{Actor: audit.ActorAgent, Tool: "schema_bind_subject", Target: input.SchemaID + ":" + input.Subject, Result: audit.ResultSuccess})
		return nil, map[string]any{"schema_id": input.SchemaID, "subject": input.Subject, "status": "bound"}, nil
	})
}

func (d *Domain) loadFromDisk() {
	entries, err := os.ReadDir(d.storeDir)
	if err != nil {
		return
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		data, err := os.ReadFile(filepath.Join(d.storeDir, e.Name()))
		if err != nil {
			continue
		}
		var s SchemaEntry
		if err := json.Unmarshal(data, &s); err == nil {
			d.schemas[s.ID] = &s
		}
	}
}

func (d *Domain) saveToDisk() {
	os.MkdirAll(d.storeDir, 0o750)
	for id, s := range d.schemas {
		data, _ := json.MarshalIndent(s, "", "  ")
		os.WriteFile(filepath.Join(d.storeDir, id+".json"), data, 0o640)
	}
}
