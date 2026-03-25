package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/ducmami/dmcp-nats/internal/server"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	domainBackup "github.com/ducmami/dmcp-nats/domains/backup"
	domainBenchmark "github.com/ducmami/dmcp-nats/domains/benchmark"
	domainInspection "github.com/ducmami/dmcp-nats/domains/inspection"
	domainJS "github.com/ducmami/dmcp-nats/domains/jetstream"
	domainKV "github.com/ducmami/dmcp-nats/domains/kv"
	domainMessaging "github.com/ducmami/dmcp-nats/domains/messaging"
	domainMonitoring "github.com/ducmami/dmcp-nats/domains/monitoring"
	domainObjStore "github.com/ducmami/dmcp-nats/domains/objectstore"
	domainPrompts "github.com/ducmami/dmcp-nats/domains/prompts"
	domainSchema "github.com/ducmami/dmcp-nats/domains/schema"
	domainServices "github.com/ducmami/dmcp-nats/domains/services"
)

func main() {
	opts := server.DefaultOptions()

	flag.StringVar(&opts.ContextDir, "context-dir", opts.ContextDir, "directory for NATS context configs")
	flag.StringVar(&opts.ActiveContext, "active-context", os.Getenv("DMCP_NATS_CONTEXT"), "default active NATS context name (env: DMCP_NATS_CONTEXT)")
	flag.StringVar(&opts.AuditDir, "audit-dir", opts.AuditDir, "directory for audit logs")
	flag.StringVar(&opts.Transport, "transport", opts.Transport, "MCP transport (stdio)")
	flag.StringVar(&opts.Version, "version", opts.Version, "server version")
	flag.Parse()

	srv, err := server.New(opts)
	if err != nil {
		log.Fatalf("Failed to create server: %v", err)
	}
	defer srv.Shutdown()

	deps := srv.Deps()

	domainJS.Register(srv.MCPServer(), deps.ConnMgr, deps.CtxMgr, deps.PolicyEng, deps.AuditLog)
	domainKV.Register(srv.MCPServer(), deps.ConnMgr, deps.CtxMgr, deps.PolicyEng, deps.AuditLog)
	domainObjStore.Register(srv.MCPServer(), deps.ConnMgr, deps.CtxMgr, deps.PolicyEng, deps.AuditLog)
	domainMessaging.Register(srv.MCPServer(), deps.ConnMgr, deps.CtxMgr, deps.PolicyEng, deps.AuditLog)
	domainServices.Register(srv.MCPServer(), deps.ConnMgr, deps.CtxMgr, deps.PolicyEng, deps.AuditLog)
	domainMonitoring.Register(srv.MCPServer(), deps.ConnMgr, deps.CtxMgr, deps.PolicyEng, deps.AuditLog)
	domainInspection.Register(srv.MCPServer(), deps.ConnMgr, deps.CtxMgr, deps.PolicyEng, deps.AuditLog)
	domainBackup.Register(srv.MCPServer(), deps.ConnMgr, deps.CtxMgr, deps.PolicyEng, deps.AuditLog)
	domainBenchmark.Register(srv.MCPServer(), deps.ConnMgr, deps.CtxMgr, deps.PolicyEng, deps.AuditLog)
	domainSchema.Register(srv.MCPServer(), deps.ConnMgr, deps.CtxMgr, deps.PolicyEng, deps.AuditLog)
	domainPrompts.Register(srv.MCPServer(), deps.CtxMgr)
	registerContextTools(srv)

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	if err := srv.Run(ctx); err != nil {
		log.Fatalf("Server error: %v", err)
	}
}

func registerContextTools(srv *server.Server) {
	deps := srv.Deps()
	mcpSrv := srv.MCPServer()

	type ContextListInput struct{}
	type ContextGetInput struct {
		Name string `json:"name" jsonschema:"context name to retrieve"`
	}
	type ContextSetActiveInput struct {
		Name string `json:"name" jsonschema:"context name to set as active"`
	}
	type ContextValidateInput struct {
		Name string `json:"name,omitempty" jsonschema:"context name to validate, uses active if empty"`
	}
	type ContextTestInput struct {
		Name string `json:"name,omitempty" jsonschema:"context name to test, uses active if empty"`
	}
	type ContextAccountInput struct {
		Name string `json:"name,omitempty" jsonschema:"context name, uses active if empty"`
	}

	mcp.AddTool(mcpSrv, &mcp.Tool{
		Name:        "context_list",
		Description: "List all configured NATS contexts",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input ContextListInput) (*mcp.CallToolResult, any, error) {
		contexts, err := deps.CtxMgr.List()
		if err != nil {
			return nil, nil, err
		}
		active, _ := deps.CtxMgr.GetActive()
		result := map[string]any{
			"contexts": contexts,
			"active":   active,
			"total":    len(contexts),
		}
		return nil, result, nil
	})

	mcp.AddTool(mcpSrv, &mcp.Tool{
		Name:        "context_get",
		Description: "Get details of a specific NATS context",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input ContextGetInput) (*mcp.CallToolResult, any, error) {
		nctx, err := deps.CtxMgr.Get(input.Name)
		if err != nil {
			return nil, nil, err
		}
		return nil, nctx, nil
	})

	mcp.AddTool(mcpSrv, &mcp.Tool{
		Name:        "context_set_active",
		Description: "Set the active NATS context for subsequent operations",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input ContextSetActiveInput) (*mcp.CallToolResult, any, error) {
		if err := deps.CtxMgr.SetActive(input.Name); err != nil {
			return nil, nil, err
		}
		return nil, map[string]any{"active": input.Name, "status": "ok"}, nil
	})

	mcp.AddTool(mcpSrv, &mcp.Tool{
		Name:        "context_validate",
		Description: "Validate a NATS context configuration (check fields, creds existence)",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input ContextValidateInput) (*mcp.CallToolResult, any, error) {
		nctx, err := deps.CtxMgr.ResolveContext(input.Name)
		if err != nil {
			return nil, nil, err
		}
		issues := []string{}
		if nctx.URL == "" {
			issues = append(issues, "URL is empty")
		}
		valid := len(issues) == 0
		return nil, map[string]any{"name": nctx.Name, "valid": valid, "issues": issues}, nil
	})

	mcp.AddTool(mcpSrv, &mcp.Tool{
		Name:        "context_test_connectivity",
		Description: "Test connectivity to a NATS server using the specified context",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input ContextTestInput) (*mcp.CallToolResult, any, error) {
		result, err := deps.ConnMgr.TestConnection(input.Name)
		if err != nil {
			return nil, nil, err
		}
		return nil, result, nil
	})

	mcp.AddTool(mcpSrv, &mcp.Tool{
		Name:        "context_get_account_capabilities",
		Description: "Get JetStream account capabilities and limits for the given context",
	}, func(ctx context.Context, req *mcp.CallToolRequest, input ContextAccountInput) (*mcp.CallToolResult, any, error) {
		info, err := deps.ConnMgr.GetAccountInfo(input.Name)
		if err != nil {
			return nil, nil, err
		}
		return nil, info, nil
	})
}
