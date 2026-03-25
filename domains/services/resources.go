package services

import (
	"context"
	"time"

	"github.com/ducmami/dmcp-nats/pkg/convert"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func (d *Domain) registerResources(srv *mcp.Server) {
	srv.AddResource(
		&mcp.Resource{
			URI:         "nats://services",
			Name:        "NATS Services",
			Description: "List all discovered NATS micro services",
			MIMEType:    "application/json",
		},
		func(ctx context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
			nc, err := d.connMgr.GetConn("")
			if err != nil {
				return nil, err
			}

			services, err := discoverServices(nc, "$SRV.INFO", 2*time.Second)
			if err != nil {
				return nil, err
			}

			return &mcp.ReadResourceResult{
				Contents: []*mcp.ResourceContents{
					{URI: req.Params.URI, Text: convert.ToJSON(services), MIMEType: "application/json"},
				},
			}, nil
		},
	)
}
