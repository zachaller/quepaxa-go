//go:build !(darwin || dragonfly || freebsd || linux || netbsd || openbsd)

package vfs

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// On platforms without flock(2) the OS FS falls back to an in-process lock
// table. It prevents a path from being locked twice within one process but
// provides no protection against other processes.
var (
	procLocksMu sync.Mutex
	procLocks   = map[string]bool{}
)

type procLock struct {
	once sync.Once
	key  string
}

func (l *procLock) Close() error {
	l.once.Do(func() {
		procLocksMu.Lock()
		delete(procLocks, l.key)
		procLocksMu.Unlock()
	})
	return nil
}

func lockFile(name string) (io.Closer, error) {
	f, err := os.OpenFile(name, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	if err := f.Close(); err != nil {
		return nil, err
	}
	key, err := filepath.Abs(name)
	if err != nil {
		return nil, err
	}
	procLocksMu.Lock()
	defer procLocksMu.Unlock()
	if procLocks[key] {
		return nil, fmt.Errorf("lock %s: %w", name, ErrLocked)
	}
	procLocks[key] = true
	return &procLock{key: key}, nil
}
