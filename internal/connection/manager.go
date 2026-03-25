package connection

import (
	"context"
	"sync"
	"time"

	nctx "github.com/ducmami/dmcp-nats/internal/context"
	"github.com/ducmami/dmcp-nats/internal/errors"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type Manager struct {
	mu    sync.RWMutex
	conns map[string]*connEntry
	ctxMgr *nctx.Manager
}

type connEntry struct {
	nc       *nats.Conn
	js       jetstream.JetStream
	created  time.Time
}

func NewManager(ctxMgr *nctx.Manager) *Manager {
	return &Manager{
		conns:  make(map[string]*connEntry),
		ctxMgr: ctxMgr,
	}
}

func (m *Manager) GetConn(ctxName string) (*nats.Conn, error) {
	entry, err := m.getOrCreate(ctxName)
	if err != nil {
		return nil, err
	}
	return entry.nc, nil
}

func (m *Manager) GetJetStream(ctxName string) (jetstream.JetStream, error) {
	entry, err := m.getOrCreate(ctxName)
	if err != nil {
		return nil, err
	}
	return entry.js, nil
}

func (m *Manager) GetKV(ctxName, bucket string) (jetstream.KeyValue, error) {
	js, err := m.GetJetStream(ctxName)
	if err != nil {
		return nil, err
	}
	kv, err := js.KeyValue(context.Background(), bucket)
	if err != nil {
		return nil, errors.Newf(errors.ResourceNotFound, "KV bucket %q not found: %v", bucket, err)
	}
	return kv, nil
}

func (m *Manager) GetObjectStore(ctxName, bucket string) (jetstream.ObjectStore, error) {
	js, err := m.GetJetStream(ctxName)
	if err != nil {
		return nil, err
	}
	obs, err := js.ObjectStore(context.Background(), bucket)
	if err != nil {
		return nil, errors.Newf(errors.ResourceNotFound, "Object store bucket %q not found: %v", bucket, err)
	}
	return obs, nil
}

func (m *Manager) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for name, entry := range m.conns {
		entry.nc.Close()
		delete(m.conns, name)
	}
	return nil
}

func (m *Manager) getOrCreate(ctxName string) (*connEntry, error) {
	resolved, err := m.ctxMgr.ResolveContext(ctxName)
	if err != nil {
		return nil, err
	}
	key := resolved.Name

	m.mu.RLock()
	if entry, ok := m.conns[key]; ok {
		if entry.nc.IsConnected() {
			m.mu.RUnlock()
			return entry, nil
		}
	}
	m.mu.RUnlock()

	m.mu.Lock()
	defer m.mu.Unlock()

	if entry, ok := m.conns[key]; ok {
		if entry.nc.IsConnected() {
			return entry, nil
		}
		entry.nc.Close()
		delete(m.conns, key)
	}

	nc, err := connect(resolved)
	if err != nil {
		return nil, err
	}

	js, err := createJetStream(nc, resolved)
	if err != nil {
		nc.Close()
		return nil, err
	}

	entry := &connEntry{
		nc:      nc,
		js:      js,
		created: time.Now(),
	}
	m.conns[key] = entry
	return entry, nil
}

func connect(ctx *nctx.NatsContext) (*nats.Conn, error) {
	opts := []nats.Option{
		nats.Name("dmcp-nats"),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(2 * time.Second),
		nats.Timeout(10 * time.Second),
	}

	if ctx.User != "" && ctx.Password != "" {
		opts = append(opts, nats.UserInfo(ctx.User, ctx.Password))
	}
	if ctx.Token != "" {
		opts = append(opts, nats.Token(ctx.Token))
	}
	if ctx.Creds != "" {
		opts = append(opts, nats.UserCredentials(ctx.Creds))
	}
	if ctx.NKey != "" {
		opt, err := nats.NkeyOptionFromSeed(ctx.NKey)
		if err != nil {
			return nil, errors.Newf(errors.AuthFailed, "invalid NKey: %v", err)
		}
		opts = append(opts, opt)
	}
	if ctx.Cert != "" && ctx.Key != "" {
		opts = append(opts, nats.ClientCert(ctx.Cert, ctx.Key))
	}
	if ctx.CA != "" {
		opts = append(opts, nats.RootCAs(ctx.CA))
	}
	if ctx.InboxPrefix != "" {
		opts = append(opts, nats.CustomInboxPrefix(ctx.InboxPrefix))
	}

	url := ctx.URL
	if url == "" {
		url = nats.DefaultURL
	}

	nc, err := nats.Connect(url, opts...)
	if err != nil {
		return nil, errors.Newf(errors.ConnectionFailed, "failed to connect to %s: %v", url, err)
	}
	return nc, nil
}

func createJetStream(nc *nats.Conn, ctx *nctx.NatsContext) (jetstream.JetStream, error) {
	var (
		js  jetstream.JetStream
		err error
	)

	switch {
	case ctx.JSDomain != "":
		js, err = jetstream.NewWithDomain(nc, ctx.JSDomain)
	case ctx.JSAPIPrefix != "":
		js, err = jetstream.NewWithAPIPrefix(nc, ctx.JSAPIPrefix)
	default:
		js, err = jetstream.New(nc)
	}
	if err != nil {
		return nil, errors.Newf(errors.ConnectionFailed, "failed to create JetStream context: %v", err)
	}
	return js, nil
}

func (m *Manager) TestConnection(ctxName string) (*nctx.ContextValidation, error) {
	resolved, err := m.ctxMgr.ResolveContext(ctxName)
	if err != nil {
		return &nctx.ContextValidation{Name: ctxName, Valid: false, Error: err.Error()}, nil
	}

	nc, err := connect(resolved)
	if err != nil {
		return &nctx.ContextValidation{Name: resolved.Name, Valid: false, Error: err.Error()}, nil
	}
	defer nc.Close()

	v := &nctx.ContextValidation{
		Name:      resolved.Name,
		Valid:     true,
		Connected: nc.IsConnected(),
	}

	srv := nc.ConnectedServerName()
	v.ServerName = srv
	v.ServerVersion = nc.ConnectedServerVersion()
	v.ClusterName = nc.ConnectedClusterName()

	js, err := createJetStream(nc, resolved)
	if err == nil {
		info, err := js.AccountInfo(context.Background())
		if err == nil && info != nil {
			v.JetStream = true
		}
	}

	return v, nil
}

func (m *Manager) GetAccountInfo(ctxName string) (map[string]any, error) {
	js, err := m.GetJetStream(ctxName)
	if err != nil {
		return nil, err
	}

	info, err := js.AccountInfo(context.Background())
	if err != nil {
		return nil, errors.Newf(errors.ConnectionFailed, "failed to get account info: %v", err)
	}

	return map[string]any{
		"memory":    info.Memory,
		"storage":   info.Store,
		"streams":   info.Streams,
		"consumers": info.Consumers,
		"domain":    info.Domain,
		"api": map[string]any{
			"total":  info.API.Total,
			"errors": info.API.Errors,
		},
		"limits": map[string]any{
			"max_memory":    info.Limits.MaxMemory,
			"max_storage":   info.Limits.MaxStore,
			"max_streams":   info.Limits.MaxStreams,
			"max_consumers": info.Limits.MaxConsumers,
		},
	}, nil
}

func (m *Manager) GetServerInfo(ctxName string) (map[string]any, error) {
	nc, err := m.GetConn(ctxName)
	if err != nil {
		return nil, err
	}

	return map[string]any{
		"server_name":    nc.ConnectedServerName(),
		"server_version": nc.ConnectedServerVersion(),
		"server_id":      nc.ConnectedServerId(),
		"cluster_name":   nc.ConnectedClusterName(),
		"connected_url":  nc.ConnectedUrl(),
		"client_ip":      nc.ConnectedAddr(),
		"max_payload":    nc.MaxPayload(),
	}, nil
}
