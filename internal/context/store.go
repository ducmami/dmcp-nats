package context

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"

	"github.com/ducmami/dmcp-nats/internal/errors"
)

type Store struct {
	dir string
}

func NewStore(dir string) (*Store, error) {
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, errors.Newf(errors.InternalError, "failed to create context dir: %v", err)
	}
	return &Store{dir: dir}, nil
}

func (s *Store) List() ([]NatsContext, error) {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return nil, errors.Newf(errors.InternalError, "failed to read context dir: %v", err)
	}

	var contexts []NatsContext
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		ctx, err := s.load(e.Name())
		if err != nil {
			continue
		}
		contexts = append(contexts, *ctx)
	}
	return contexts, nil
}

func (s *Store) Get(name string) (*NatsContext, error) {
	ctx, err := s.load(name + ".json")
	if err != nil {
		return nil, err
	}
	return ctx, nil
}

func (s *Store) Save(ctx *NatsContext) error {
	data, err := json.MarshalIndent(ctx, "", "  ")
	if err != nil {
		return errors.Newf(errors.InternalError, "failed to marshal context: %v", err)
	}

	fp := filepath.Join(s.dir, ctx.Name+".json")
	return os.WriteFile(fp, data, 0o640)
}

func (s *Store) Delete(name string) error {
	fp := filepath.Join(s.dir, name+".json")
	if _, err := os.Stat(fp); os.IsNotExist(err) {
		return errors.New(errors.ContextNotFound, "context not found: "+name)
	}
	return os.Remove(fp)
}

func (s *Store) load(filename string) (*NatsContext, error) {
	fp := filepath.Join(s.dir, filename)
	data, err := os.ReadFile(fp)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, errors.New(errors.ContextNotFound, "context not found: "+filename)
		}
		return nil, errors.Newf(errors.InternalError, "failed to read context file: %v", err)
	}

	var ctx NatsContext
	if err := json.Unmarshal(data, &ctx); err != nil {
		return nil, errors.Newf(errors.InternalError, "failed to unmarshal context: %v", err)
	}
	if ctx.Name == "" {
		ctx.Name = strings.TrimSuffix(filename, ".json")
	}
	return &ctx, nil
}
