package schema

import (
	"context"

	"github.com/ducmami/dmcp-nats/pkg/convert"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func (d *Domain) registerResources(srv *mcp.Server) {
	srv.AddResource(
		&mcp.Resource{
			URI:         "nats://schemas",
			Name:        "Schema Registry",
			Description: "List all schemas in the local registry",
			MIMEType:    "application/json",
		},
		func(ctx context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
			d.mu.RLock()
			defer d.mu.RUnlock()

			var schemas []*SchemaEntry
			for _, s := range d.schemas {
				schemas = append(schemas, s)
			}

			return &mcp.ReadResourceResult{
				Contents: []*mcp.ResourceContents{
					{URI: req.Params.URI, Text: convert.ToJSON(schemas), MIMEType: "application/json"},
				},
			}, nil
		},
	)
}
