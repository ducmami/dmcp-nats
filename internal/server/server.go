package server

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/ducmami/dmcp-nats/internal/audit"
	nctx "github.com/ducmami/dmcp-nats/internal/context"
	"github.com/ducmami/dmcp-nats/internal/connection"
	"github.com/ducmami/dmcp-nats/internal/policy"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type Server struct {
	mcpServer *mcp.Server
	opts      *Options
	ctxMgr    *nctx.Manager
	connMgr   *connection.Manager
	policyEng *policy.Engine
	auditLog  *audit.Logger
}

type Dependencies struct {
	CtxMgr    *nctx.Manager
	ConnMgr   *connection.Manager
	PolicyEng *policy.Engine
	AuditLog  *audit.Logger
}

func New(opts *Options) (*Server, error) {
	store, err := nctx.NewStore(opts.ContextDir)
	if err != nil {
		return nil, fmt.Errorf("failed to create context store: %w", err)
	}
	ctxMgr := nctx.NewManager(store)

	if opts.ActiveContext != "" {
		if err := ctxMgr.SetActive(opts.ActiveContext); err != nil {
			return nil, fmt.Errorf("failed to set active context %q: %w", opts.ActiveContext, err)
		}
		log.Printf("Active context: %s", opts.ActiveContext)
	} else {
		contexts, _ := ctxMgr.List()
		if len(contexts) == 1 {
			ctxMgr.SetActive(contexts[0].Name)
			log.Printf("Auto-selected context: %s", contexts[0].Name)
		}
	}

	connMgr := connection.NewManager(ctxMgr)

	policyEng := policy.NewEngine()

	auditLog, err := audit.NewLogger(opts.AuditDir)
	if err != nil {
		return nil, fmt.Errorf("failed to create audit logger: %w", err)
	}

	mcpServer := mcp.NewServer(
		&mcp.Implementation{
			Name:    "dmcp-nats",
			Version: opts.Version,
		},
		nil,
	)

	s := &Server{
		mcpServer: mcpServer,
		opts:      opts,
		ctxMgr:    ctxMgr,
		connMgr:   connMgr,
		policyEng: policyEng,
		auditLog:  auditLog,
	}

	return s, nil
}

func (s *Server) MCPServer() *mcp.Server {
	return s.mcpServer
}

func (s *Server) Deps() *Dependencies {
	return &Dependencies{
		CtxMgr:    s.ctxMgr,
		ConnMgr:   s.connMgr,
		PolicyEng: s.policyEng,
		AuditLog:  s.auditLog,
	}
}

func (s *Server) Run(ctx context.Context) error {
	log.Printf("Starting dmcp-nats MCP server %s (transport=%s)", s.opts.Version, s.opts.Transport)

	switch s.opts.Transport {
	case "stdio":
		return s.mcpServer.Run(ctx, &mcp.StdioTransport{})
	default:
		return fmt.Errorf("unsupported transport: %s", s.opts.Transport)
	}
}

func (s *Server) Shutdown() {
	if s.connMgr != nil {
		s.connMgr.Close()
	}
	if s.auditLog != nil {
		s.auditLog.Close()
	}
}

func (s *Server) AuditTool(ctxName, tool, target string, args any, result string, dur time.Duration, err error) {
	ev := audit.Event{
		Actor:         audit.ActorAgent,
		Context:       ctxName,
		Tool:          tool,
		Target:        target,
		ArgsHash:      audit.HashArgs(args),
		Result:        result,
		DurationMs:    dur.Milliseconds(),
		CorrelationID: fmt.Sprintf("%d", time.Now().UnixNano()),
	}
	if err != nil {
		ev.Result = audit.ResultFailed
		ev.ErrorMessage = err.Error()
	}
	s.auditLog.Log(ev)
}
