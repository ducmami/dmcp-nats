package objectstore

import (
	"context"

	"github.com/ducmami/dmcp-nats/internal/errors"
	"github.com/ducmami/dmcp-nats/pkg/convert"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func (d *Domain) registerResources(srv *mcp.Server) {
	srv.AddResourceTemplate(
		&mcp.ResourceTemplate{
			URITemplate: "nats://obj/{bucket}/inventory",
			Name:        "Object Store Inventory",
			Description: "List all objects in an Object Store bucket with metadata",
			MIMEType:    "application/json",
		},
		func(ctx context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
			prefix := "nats://obj/"
			suffix := "/inventory"
			if len(req.Params.URI) <= len(prefix)+len(suffix) {
				return nil, errors.New(errors.ValidationFailed, "bucket name required")
			}
			bucket := req.Params.URI[len(prefix) : len(req.Params.URI)-len(suffix)]

			obs, err := d.connMgr.GetObjectStore("", bucket)
			if err != nil {
				return nil, err
			}

			objects, err := obs.List(ctx)
			if err != nil {
				return nil, errors.Newf(errors.InternalError, "listing objects: %v", err)
			}

			var items []map[string]any
			for _, obj := range objects {
				items = append(items, map[string]any{
					"name":     obj.Name,
					"size":     obj.Size,
					"chunks":   obj.Chunks,
					"digest":   obj.Digest,
					"mod_time": obj.ModTime,
					"deleted":  obj.Deleted,
				})
			}

			result := map[string]any{"bucket": bucket, "objects": items, "total": len(items)}
			return &mcp.ReadResourceResult{
				Contents: []*mcp.ResourceContents{
					{URI: req.Params.URI, Text: convert.ToJSON(result), MIMEType: "application/json"},
				},
			}, nil
		},
	)
}
