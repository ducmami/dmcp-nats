package audit

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/ducmami/dmcp-nats/internal/errors"
)

type Logger struct {
	mu       sync.Mutex
	file     *os.File
	filePath string
	encoder  *json.Encoder
}

func NewLogger(dir string) (*Logger, error) {
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, errors.Newf(errors.InternalError, "failed to create audit dir: %v", err)
	}

	filename := fmt.Sprintf("audit-%s.jsonl", time.Now().Format("2006-01-02"))
	fp := filepath.Join(dir, filename)

	f, err := os.OpenFile(fp, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o640)
	if err != nil {
		return nil, errors.Newf(errors.InternalError, "failed to open audit file: %v", err)
	}

	return &Logger{
		file:     f,
		filePath: fp,
		encoder:  json.NewEncoder(f),
	}, nil
}

func (l *Logger) Log(event Event) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if event.Timestamp.IsZero() {
		event.Timestamp = time.Now().UTC()
	}

	if err := l.encoder.Encode(event); err != nil {
		log.Printf("audit: failed to write event: %v", err)
	}
}

func (l *Logger) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.file != nil {
		return l.file.Close()
	}
	return nil
}

func HashArgs(args any) string {
	data, err := json.Marshal(args)
	if err != nil {
		return ""
	}
	h := sha256.Sum256(data)
	return fmt.Sprintf("%x", h[:8])
}
