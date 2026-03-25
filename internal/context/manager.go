package context

import (
	"sync"

	"github.com/ducmami/dmcp-nats/internal/errors"
)

type Manager struct {
	mu     sync.RWMutex
	store  *Store
	active string
}

func NewManager(store *Store) *Manager {
	return &Manager{store: store}
}

func (m *Manager) List() ([]NatsContext, error) {
	return m.store.List()
}

func (m *Manager) Get(name string) (*NatsContext, error) {
	return m.store.Get(name)
}

func (m *Manager) Save(ctx *NatsContext) error {
	return m.store.Save(ctx)
}

func (m *Manager) Delete(name string) error {
	return m.store.Delete(name)
}

func (m *Manager) SetActive(name string) error {
	_, err := m.store.Get(name)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.active = name
	return nil
}

func (m *Manager) GetActive() (string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.active == "" {
		return "", errors.New(errors.ContextNotFound, "no active context set")
	}
	return m.active, nil
}

func (m *Manager) GetActiveContext() (*NatsContext, error) {
	name, err := m.GetActive()
	if err != nil {
		return nil, err
	}
	return m.store.Get(name)
}

func (m *Manager) ResolveContext(name string) (*NatsContext, error) {
	if name != "" {
		return m.store.Get(name)
	}
	return m.GetActiveContext()
}
