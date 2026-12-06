package node

import (
	quepaxa "github.com/zachaller/quepaxa-go"
)

// MemStorage adapts quepaxa.MemoryStorage to Storage. It is not durable:
// use it for tests and ephemeral replicas only.
type MemStorage struct {
	*quepaxa.MemoryStorage
}

// NewMemStorage returns an empty in-memory storage.
func NewMemStorage() *MemStorage { return &MemStorage{quepaxa.NewMemoryStorage()} }

// Persist implements Storage.
func (s *MemStorage) Persist(rd *quepaxa.Ready) error {
	s.Apply(rd)
	return nil
}

// Close implements Storage.
func (s *MemStorage) Close() error { return nil }
