package membership

import (
	"context"
	"errors"
)

// Platform is what membership needs from the environment.
type Platform interface {
	// LoadRecord reads the record and its version for StoreRecord. It
	// returns ErrNoRecord if there is none. The read may be stale (a
	// cached read): every change goes through StoreRecord, which refuses
	// a stale version.
	LoadRecord(ctx context.Context) (rec []byte, version string, err error)
	// StoreRecord replaces the record if its version is still version ("":
	// create it, if absent). It returns ErrConflict otherwise.
	StoreRecord(ctx context.Context, rec []byte, version string) (newVersion string, err error)
	// Pod reads a pod by name, uncached: the result must reflect every
	// change made before the call.
	Pod(ctx context.Context, name string) (Pod, error)
}

// Pod is what membership needs to know about a pod.
type Pod struct {
	Exists bool
	UID    string
	// Terminal: the pod's phase is Failed or Succeeded, so its containers
	// will not run again.
	Terminal bool
}

// Errors returned by a Platform.
var (
	ErrNoRecord = errors.New("membership: no cluster record")
	ErrConflict = errors.New("membership: record changed concurrently")
)
