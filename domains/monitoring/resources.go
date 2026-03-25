package monitoring

import (
	"context"
	"time"

	"github.com/ducmami/dmcp-nats/pkg/convert"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func (d *Domain) registerResources(srv *mcp.Server) {
	srv.AddResource(
		&mcp.Resource{
			URI:         "nats://monitoring/health",
			Name:        "NATS Health",
			Description: "Overall health report for the connected NATS cluster",
			MIMEType:    "application/json",
		},
		func(ctx context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
			health := map[string]any{
				"timestamp": time.Now().UTC(),
				"status":    "unknown",
			}

			serverInfo, err := d.connMgr.GetServerInfo("")
			if err == nil {
				health["status"] = "connected"
				health["server"] = serverInfo
			} else {
				health["status"] = "disconnected"
				health["error"] = err.Error()
			}

			accountInfo, err := d.connMgr.GetAccountInfo("")
			if err == nil {
				health["jetstream"] = accountInfo
			}

			return &mcp.ReadResourceResult{
				Contents: []*mcp.ResourceContents{
					{URI: req.Params.URI, Text: convert.ToJSON(health), MIMEType: "application/json"},
				},
			}, nil
		},
	)
}
