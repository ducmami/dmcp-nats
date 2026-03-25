package prompts

import (
	"context"
	"fmt"

	nctx "github.com/ducmami/dmcp-nats/internal/context"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func Register(srv *mcp.Server, ctxMgr *nctx.Manager) {
	srv.AddPrompt(&mcp.Prompt{
		Name:        "diagnose_consumer_lag",
		Description: "Diagnose why a JetStream consumer has high lag and recommend fixes",
		Arguments: []*mcp.PromptArgument{
			{Name: "stream", Description: "stream name", Required: true},
			{Name: "consumer", Description: "consumer name", Required: true},
			{Name: "context", Description: "NATS context name", Required: false},
		},
	}, func(ctx context.Context, req *mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
		stream := req.Params.Arguments["stream"]
		consumer := req.Params.Arguments["consumer"]
		natsCtx := req.Params.Arguments["context"]

		ctxClause := ""
		if natsCtx != "" {
			ctxClause = fmt.Sprintf(" in context %q", natsCtx)
		}

		return &mcp.GetPromptResult{
			Description: fmt.Sprintf("Diagnose consumer lag for %s/%s", stream, consumer),
			Messages: []*mcp.PromptMessage{
				{
					Role: "user",
					Content: &mcp.TextContent{
						Text: fmt.Sprintf(`I need to diagnose why consumer %q on stream %q%s has high lag.

Please follow these steps:
1. Use inspect_consumer_health to check the consumer's current state
2. Use js_consumer_get to review the consumer configuration
3. Use js_stream_get to check the stream configuration and state
4. Use js_consumer_get_lag_report for detailed lag metrics

Based on the findings, provide:
- Root cause analysis of the lag
- Whether the consumer config (ack_wait, max_deliver, max_ack_pending) is appropriate
- Whether there are poison messages causing redelivery loops
- Recommended configuration changes
- Whether the consumer needs to be recreated with different settings`, consumer, stream, ctxClause),
					},
				},
			},
		}, nil
	})

	srv.AddPrompt(&mcp.Prompt{
		Name:        "review_stream_configuration",
		Description: "Review a JetStream stream configuration for best practices and potential issues",
		Arguments: []*mcp.PromptArgument{
			{Name: "stream", Description: "stream name to review", Required: true},
			{Name: "context", Description: "NATS context name", Required: false},
		},
	}, func(ctx context.Context, req *mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
		stream := req.Params.Arguments["stream"]

		return &mcp.GetPromptResult{
			Description: fmt.Sprintf("Review stream configuration for %s", stream),
			Messages: []*mcp.PromptMessage{
				{
					Role: "user",
					Content: &mcp.TextContent{
						Text: fmt.Sprintf(`Review the JetStream stream %q configuration for best practices.

Please:
1. Use js_stream_get to retrieve the full configuration and state
2. Use js_consumer_list to see all consumers on this stream
3. Use inspect_stream_health for health status

Evaluate:
- Is the retention policy appropriate for the use case?
- Are max_age, max_msgs, max_bytes set to reasonable limits?
- Is the replication factor appropriate for the environment?
- Are discard policies correct?
- Is the duplicate window configured?
- Are there too many subjects or consumers?
- Is storage type (file vs memory) appropriate?
- Any risks with current configuration (data loss, resource exhaustion)?

Provide a summary with specific recommendations.`, stream),
					},
				},
			},
		}, nil
	})

	srv.AddPrompt(&mcp.Prompt{
		Name:        "generate_cluster_health_report",
		Description: "Generate a comprehensive health report for the NATS cluster",
		Arguments: []*mcp.PromptArgument{
			{Name: "context", Description: "NATS context name", Required: false},
		},
	}, func(ctx context.Context, req *mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
		return &mcp.GetPromptResult{
			Description: "Generate cluster health report",
			Messages: []*mcp.PromptMessage{
				{
					Role: "user",
					Content: &mcp.TextContent{
						Text: `Generate a comprehensive NATS cluster health report.

Please collect data using these tools:
1. inspect_system_account - Account capabilities and JetStream limits
2. monitor_servers - Server status and resource usage
3. monitor_streams - All streams with message counts
4. monitor_consumers - All consumers with lag info
5. monitor_services - Discovered services
6. inspect_stream_health - Stream replica health (for all streams)

Generate a report covering:
- Cluster Overview: servers, version, uptime
- JetStream Summary: streams, consumers, storage usage vs limits
- Stream Health: any streams with replica issues, high message counts
- Consumer Health: any consumers with high lag, ack pending, redeliveries
- Service Status: discovered services and instance counts
- Risk Assessment: potential issues that need attention
- Recommendations: prioritized list of actions

Format as a clear, structured report with sections.`,
					},
				},
			},
		}, nil
	})

	srv.AddPrompt(&mcp.Prompt{
		Name:        "prepare_backup_plan",
		Description: "Create a backup plan for NATS JetStream assets",
		Arguments: []*mcp.PromptArgument{
			{Name: "context", Description: "NATS context name", Required: false},
		},
	}, func(ctx context.Context, req *mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
		return &mcp.GetPromptResult{
			Description: "Prepare backup plan",
			Messages: []*mcp.PromptMessage{
				{
					Role: "user",
					Content: &mcp.TextContent{
						Text: `Create a backup plan for NATS JetStream assets.

1. Use js_stream_list to inventory all streams
2. Use kv_bucket_list to inventory all KV buckets
3. Use obj_bucket_list to inventory all object stores
4. Use inspect_system_account for account limits

For each asset, document:
- Name and configuration
- Data size and message count
- Criticality assessment
- Recommended backup strategy (config-only vs full data)
- Estimated backup size and duration

Provide a prioritized backup schedule and retention recommendations.`,
					},
				},
			},
		}, nil
	})

	srv.AddPrompt(&mcp.Prompt{
		Name:        "investigate_service_latency",
		Description: "Investigate latency issues with a NATS micro service",
		Arguments: []*mcp.PromptArgument{
			{Name: "service", Description: "service name to investigate", Required: true},
			{Name: "context", Description: "NATS context name", Required: false},
		},
	}, func(ctx context.Context, req *mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
		service := req.Params.Arguments["service"]
		return &mcp.GetPromptResult{
			Description: fmt.Sprintf("Investigate latency for service %s", service),
			Messages: []*mcp.PromptMessage{
				{
					Role: "user",
					Content: &mcp.TextContent{
						Text: fmt.Sprintf(`Investigate latency issues with NATS micro service %q.

1. Use svc_ping to measure round-trip time
2. Use svc_stats to check request counts, error rates, processing times
3. Use svc_get to review service configuration and endpoints
4. Use monitor_servers to check server resource usage

Analyze:
- Is the service responding? What is the RTT?
- What are the error rates?
- How do processing times compare to SLO expectations?
- Are there instance count issues (too few)?
- Server resource pressure affecting performance?

Provide root cause analysis and recommendations.`, service),
					},
				},
			},
		}, nil
	})

	srv.AddPrompt(&mcp.Prompt{
		Name:        "check_schema_compatibility_before_deploy",
		Description: "Check schema compatibility before deploying a schema change",
		Arguments: []*mcp.PromptArgument{
			{Name: "subject", Description: "NATS subject pattern", Required: true},
			{Name: "context", Description: "NATS context name", Required: false},
		},
	}, func(ctx context.Context, req *mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
		subject := req.Params.Arguments["subject"]
		return &mcp.GetPromptResult{
			Description: fmt.Sprintf("Check schema compatibility for %s", subject),
			Messages: []*mcp.PromptMessage{
				{
					Role: "user",
					Content: &mcp.TextContent{
						Text: fmt.Sprintf(`Check schema compatibility before deploying changes to subject %q.

1. Use schema_list to find schemas bound to this subject
2. Use schema_get to retrieve the current schema
3. Use schema_validate_payload to test sample messages

Evaluate:
- Are existing consumers compatible with the new schema?
- Will the change break backward compatibility?
- What is the recommended migration strategy?`, subject),
					},
				},
			},
		}, nil
	})
}
