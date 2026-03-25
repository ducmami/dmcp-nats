package jobs

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/ducmami/dmcp-nats/internal/errors"
)

type Manager struct {
	mu   sync.RWMutex
	jobs map[string]*Job
	seq  int64
}

func NewManager() *Manager {
	return &Manager{
		jobs: make(map[string]*Job),
	}
}

func (m *Manager) Create(jobType, ctxName, target string) *Job {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.seq++
	id := fmt.Sprintf("job-%d-%d", time.Now().Unix(), m.seq)

	job := &Job{
		ID:        id,
		Type:      jobType,
		Status:    StatusPending,
		CreatedAt: time.Now().UTC(),
		UpdatedAt: time.Now().UTC(),
		Context:   ctxName,
		Target:    target,
	}

	m.jobs[id] = job
	return job
}

func (m *Manager) Get(id string) (*Job, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	job, ok := m.jobs[id]
	if !ok {
		return nil, errors.New(errors.ResourceNotFound, "job not found: "+id)
	}
	return job, nil
}

func (m *Manager) Update(id string, status Status, progress float64, message string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	job, ok := m.jobs[id]
	if !ok {
		return errors.New(errors.ResourceNotFound, "job not found: "+id)
	}
	job.Status = status
	job.Progress = progress
	job.Message = message
	job.UpdatedAt = time.Now().UTC()
	return nil
}

func (m *Manager) Complete(id string, result any) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	job, ok := m.jobs[id]
	if !ok {
		return errors.New(errors.ResourceNotFound, "job not found: "+id)
	}
	job.Status = StatusCompleted
	job.Progress = 100
	job.Result = result
	job.UpdatedAt = time.Now().UTC()
	return nil
}

func (m *Manager) Fail(id string, errMsg string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	job, ok := m.jobs[id]
	if !ok {
		return errors.New(errors.ResourceNotFound, "job not found: "+id)
	}
	job.Status = StatusFailed
	job.Error = errMsg
	job.UpdatedAt = time.Now().UTC()
	return nil
}

func (m *Manager) Cancel(id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	job, ok := m.jobs[id]
	if !ok {
		return errors.New(errors.ResourceNotFound, "job not found: "+id)
	}
	job.Status = StatusCancelled
	job.UpdatedAt = time.Now().UTC()
	return nil
}

func (m *Manager) List() []*Job {
	m.mu.RLock()
	defer m.mu.RUnlock()
	result := make([]*Job, 0, len(m.jobs))
	for _, j := range m.jobs {
		result = append(result, j)
	}
	return result
}

func (m *Manager) RunAsync(job *Job, fn func(ctx context.Context, job *Job) (any, error)) {
	go func() {
		m.Update(job.ID, StatusRunning, 0, "started")
		result, err := fn(context.Background(), job)
		if err != nil {
			m.Fail(job.ID, err.Error())
		} else {
			m.Complete(job.ID, result)
		}
	}()
}
