package jetstream

import (
	"context"

	"github.com/ducmami/dmcp-nats/internal/errors"
	"github.com/ducmami/dmcp-nats/pkg/convert"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func (d *Domain) registerResources(srv *mcp.Server) {
	srv.AddResourceTemplate(
		&mcp.ResourceTemplate{
			URITemplate: "nats://streams/{stream}/config",
			Name:        "Stream Configuration",
			Description: "Get the configuration of a JetStream stream",
			MIMEType:    "application/json",
		},
		func(ctx context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
			streamName := extractParam(req.Params.URI, "nats://streams/", "/config")
			if streamName == "" {
				return nil, errors.New(errors.ValidationFailed, "stream name required")
			}

			js, err := d.connMgr.GetJetStream("")
			if err != nil {
				return nil, err
			}

			stream, err := js.Stream(ctx, streamName)
			if err != nil {
				return nil, errors.Newf(errors.ResourceNotFound, "stream %q not found: %v", streamName, err)
			}

			info, err := stream.Info(ctx)
			if err != nil {
				return nil, errors.Newf(errors.InternalError, "getting stream info: %v", err)
			}

			cfg := streamConfigToType(&info.Config)
			return &mcp.ReadResourceResult{
				Contents: []*mcp.ResourceContents{
					{URI: req.Params.URI, Text: convert.ToJSON(cfg), MIMEType: "application/json"},
				},
			}, nil
		},
	)

	srv.AddResourceTemplate(
		&mcp.ResourceTemplate{
			URITemplate: "nats://streams/{stream}/state",
			Name:        "Stream State",
			Description: "Get the runtime state of a JetStream stream (messages, bytes, sequences)",
			MIMEType:    "application/json",
		},
		func(ctx context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
			streamName := extractParam(req.Params.URI, "nats://streams/", "/state")
			if streamName == "" {
				return nil, errors.New(errors.ValidationFailed, "stream name required")
			}

			js, err := d.connMgr.GetJetStream("")
			if err != nil {
				return nil, err
			}

			stream, err := js.Stream(ctx, streamName)
			if err != nil {
				return nil, errors.Newf(errors.ResourceNotFound, "stream %q not found: %v", streamName, err)
			}

			info, err := stream.Info(ctx)
			if err != nil {
				return nil, errors.Newf(errors.InternalError, "getting stream info: %v", err)
			}

			state := streamStateToType(&info.State)
			return &mcp.ReadResourceResult{
				Contents: []*mcp.ResourceContents{
					{URI: req.Params.URI, Text: convert.ToJSON(state), MIMEType: "application/json"},
				},
			}, nil
		},
	)

	srv.AddResourceTemplate(
		&mcp.ResourceTemplate{
			URITemplate: "nats://consumers/{stream}/{consumer}/state",
			Name:        "Consumer State",
			Description: "Get the runtime state of a JetStream consumer",
			MIMEType:    "application/json",
		},
		func(ctx context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
			parts := extractTwoParts(req.Params.URI, "nats://consumers/", "/state")
			if parts[0] == "" || parts[1] == "" {
				return nil, errors.New(errors.ValidationFailed, "stream and consumer name required")
			}

			js, err := d.connMgr.GetJetStream("")
			if err != nil {
				return nil, err
			}

			stream, err := js.Stream(ctx, parts[0])
			if err != nil {
				return nil, errors.Newf(errors.ResourceNotFound, "stream %q not found: %v", parts[0], err)
			}

			consumer, err := stream.Consumer(ctx, parts[1])
			if err != nil {
				return nil, errors.Newf(errors.ResourceNotFound, "consumer %q not found: %v", parts[1], err)
			}

			info, err := consumer.Info(ctx)
			if err != nil {
				return nil, errors.Newf(errors.InternalError, "getting consumer info: %v", err)
			}

			summary := consumerInfoToSummary(parts[0], info)
			return &mcp.ReadResourceResult{
				Contents: []*mcp.ResourceContents{
					{URI: req.Params.URI, Text: convert.ToJSON(summary), MIMEType: "application/json"},
				},
			}, nil
		},
	)
}

func extractParam(uri, prefix, suffix string) string {
	if len(uri) <= len(prefix)+len(suffix) {
		return ""
	}
	return uri[len(prefix) : len(uri)-len(suffix)]
}

func extractTwoParts(uri, prefix, suffix string) [2]string {
	inner := extractParam(uri, prefix, suffix)
	for i, c := range inner {
		if c == '/' {
			return [2]string{inner[:i], inner[i+1:]}
		}
	}
	return [2]string{inner, ""}
}
