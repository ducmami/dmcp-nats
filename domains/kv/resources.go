package kv

import (
	"context"

	"github.com/ducmami/dmcp-nats/internal/errors"
	"github.com/ducmami/dmcp-nats/pkg/convert"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func (d *Domain) registerResources(srv *mcp.Server) {
	srv.AddResourceTemplate(
		&mcp.ResourceTemplate{
			URITemplate: "nats://kv/{bucket}/keys",
			Name:        "KV Bucket Keys",
			Description: "List all keys in a KV bucket",
			MIMEType:    "application/json",
		},
		func(ctx context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
			bucket := extractBucketFromURI(req.Params.URI)
			if bucket == "" {
				return nil, errors.New(errors.ValidationFailed, "bucket name required")
			}

			kv, err := d.connMgr.GetKV("", bucket)
			if err != nil {
				return nil, err
			}

			keys, err := kv.Keys(ctx)
			if err != nil {
				return nil, errors.Newf(errors.InternalError, "listing keys: %v", err)
			}

			result := map[string]any{"bucket": bucket, "keys": keys, "total": len(keys)}
			return &mcp.ReadResourceResult{
				Contents: []*mcp.ResourceContents{
					{URI: req.Params.URI, Text: convert.ToJSON(result), MIMEType: "application/json"},
				},
			}, nil
		},
	)
}

func extractBucketFromURI(uri string) string {
	prefix := "nats://kv/"
	suffix := "/keys"
	if len(uri) <= len(prefix)+len(suffix) {
		return ""
	}
	return uri[len(prefix) : len(uri)-len(suffix)]
}
