package policy

import (
	"context"
	"path/filepath"
	"sync"

	"github.com/ducmami/dmcp-nats/internal/errors"
)

type Engine struct {
	mu       sync.RWMutex
	policies map[string]*ContextPolicy
	defaults *ContextPolicy
}

func NewEngine() *Engine {
	return &Engine{
		policies: make(map[string]*ContextPolicy),
		defaults: &ContextPolicy{
			SafetyMode:       SafetyModeNormal,
			AllowWrite:       true,
			AllowDestructive: false,
			RequireApproval:  true,
		},
	}
}

func (e *Engine) SetContextPolicy(ctxName string, policy *ContextPolicy) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.policies[ctxName] = policy
}

func (e *Engine) GetContextPolicy(ctxName string) *ContextPolicy {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if p, ok := e.policies[ctxName]; ok {
		return p
	}
	return e.defaults
}

func (e *Engine) Check(_ context.Context, ctxName, tool string, opType OperationType) error {
	policy := e.GetContextPolicy(ctxName)

	if opType == OpWrite && !policy.AllowWrite {
		return errors.New(errors.PolicyDenied, "write operations are not allowed for context: "+ctxName)
	}

	if opType == OpDestructive && !policy.AllowDestructive {
		return errors.New(errors.DestructiveApprovalRequired,
			"destructive operations require explicit approval for context: "+ctxName)
	}

	if len(policy.DenyToolPatterns) > 0 {
		for _, pattern := range policy.DenyToolPatterns {
			matched, _ := filepath.Match(pattern, tool)
			if matched {
				return errors.Newf(errors.PolicyDenied, "tool %q is denied by policy for context %q", tool, ctxName)
			}
		}
	}

	if len(policy.AllowToolPatterns) > 0 {
		allowed := false
		for _, pattern := range policy.AllowToolPatterns {
			matched, _ := filepath.Match(pattern, tool)
			if matched {
				allowed = true
				break
			}
		}
		if !allowed {
			return errors.Newf(errors.PolicyDenied, "tool %q is not in the allow list for context %q", tool, ctxName)
		}
	}

	return nil
}
