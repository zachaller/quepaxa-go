package vfs

import (
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"sync"
)

// Op identifies a filesystem operation for fault injection.
type Op uint8

// Operations passed to Injector.MaybeError.
const (
	OpCreate   Op = iota // FS.Create
	OpOpen               // FS.Open and FS.OpenReadWrite
	OpWrite              // File.Write
	OpSync               // File.Sync
	OpRename             // FS.Rename
	OpRemove             // FS.Remove
	OpSyncDir            // FS.SyncDir
	OpTruncate           // File.Truncate
	OpRead               // File.Read and File.ReadAt
	OpMkdirAll           // FS.MkdirAll
	OpList               // FS.List
	OpStat               // FS.Stat and File.Stat
	OpLock               // FS.Lock
	numOps
)

var opNames = [...]string{
	OpCreate:   "create",
	OpOpen:     "open",
	OpWrite:    "write",
	OpSync:     "sync",
	OpRename:   "rename",
	OpRemove:   "remove",
	OpSyncDir:  "syncdir",
	OpTruncate: "truncate",
	OpRead:     "read",
	OpMkdirAll: "mkdirall",
	OpList:     "list",
	OpStat:     "stat",
	OpLock:     "lock",
}

func (o Op) String() string {
	if o < numOps {
		return opNames[o]
	}
	return fmt.Sprintf("Op(%d)", uint8(o))
}

// ErrInjected is wrapped by the errors produced by the injectors in this
// package.
var ErrInjected = errors.New("vfs: injected fault")

// Injector decides whether an operation fails. MaybeError is called before
// the operation is performed; a non-nil result is returned to the caller and
// the operation is not performed (except for a possible partial write, see
// PartialWriter). Implementations must be safe for concurrent use.
type Injector interface {
	MaybeError(op Op, path string) error
}

// PartialWriter may optionally be implemented by an Injector. When a Write
// of n bytes is failed by the injector, PartialWriteLen is called to decide
// how many bytes (0 <= result < n; out-of-range results are clamped) are
// written before the error is returned. Injectors that do not implement it
// fail writes without writing anything.
type PartialWriter interface {
	PartialWriteLen(path string, n int) int
}

// InjectorFunc adapts a function to the Injector interface.
type InjectorFunc func(op Op, path string) error

// MaybeError implements Injector.
func (f InjectorFunc) MaybeError(op Op, path string) error { return f(op, path) }

// RandomInjector fails each operation of the selected kinds independently
// with a fixed probability, using a seeded generator, so a sequence of
// operations produces a deterministic sequence of faults. Failed writes
// write a random prefix of the buffer.
type RandomInjector struct {
	mu   sync.Mutex
	rng  *rand.Rand
	prob float64
	ops  [numOps]bool
}

// NewRandomInjector returns an injector that fails operations of kinds ops
// (all kinds if none are given) with probability prob.
func NewRandomInjector(seed uint64, prob float64, ops ...Op) *RandomInjector {
	r := &RandomInjector{rng: rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)), prob: prob}
	for i := range r.ops {
		r.ops[i] = len(ops) == 0
	}
	for _, op := range ops {
		if op < numOps {
			r.ops[op] = true
		}
	}
	return r
}

// MaybeError implements Injector.
func (r *RandomInjector) MaybeError(op Op, path string) error {
	if op >= numOps || !r.ops[op] {
		return nil
	}
	r.mu.Lock()
	fail := r.rng.Float64() < r.prob
	r.mu.Unlock()
	if fail {
		return fmt.Errorf("%w: %s %s", ErrInjected, op, path)
	}
	return nil
}

// PartialWriteLen implements PartialWriter.
func (r *RandomInjector) PartialWriteLen(path string, n int) int {
	if n <= 0 {
		return 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.rng.IntN(n)
}

// CountInjector lets the first N operations of one kind succeed and fails
// every later operation of that kind. Operations of other kinds always
// succeed. Failed writes write nothing.
type CountInjector struct {
	mu    sync.Mutex
	op    Op
	after int
	count int
}

// NewCountInjector returns an injector that fails every operation of kind op
// after the first n.
func NewCountInjector(op Op, n int) *CountInjector {
	return &CountInjector{op: op, after: n}
}

// MaybeError implements Injector.
func (c *CountInjector) MaybeError(op Op, path string) error {
	if op != c.op {
		return nil
	}
	c.mu.Lock()
	c.count++
	fail := c.count > c.after
	c.mu.Unlock()
	if fail {
		return fmt.Errorf("%w: %s %s", ErrInjected, op, path)
	}
	return nil
}

// Count returns the number of operations of the selected kind seen so far.
func (c *CountInjector) Count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.count
}

// NewFaulty returns an FS that consults inj before every operation on inner
// and on the Files it returns. File.Close is never failed, and PathJoin is
// not an operation.
func NewFaulty(inner FS, inj Injector) FS {
	return &faultyFS{inner: inner, inj: inj}
}

type faultyFS struct {
	inner FS
	inj   Injector
}

func (f *faultyFS) wrap(file File, err error, name string) (File, error) {
	if err != nil {
		return nil, err
	}
	return &faultyFile{inner: file, inj: f.inj, name: name}, nil
}

func (f *faultyFS) Create(name string) (File, error) {
	if err := f.inj.MaybeError(OpCreate, name); err != nil {
		return nil, err
	}
	file, err := f.inner.Create(name)
	return f.wrap(file, err, name)
}

func (f *faultyFS) Open(name string) (File, error) {
	if err := f.inj.MaybeError(OpOpen, name); err != nil {
		return nil, err
	}
	file, err := f.inner.Open(name)
	return f.wrap(file, err, name)
}

func (f *faultyFS) OpenReadWrite(name string) (File, error) {
	if err := f.inj.MaybeError(OpOpen, name); err != nil {
		return nil, err
	}
	file, err := f.inner.OpenReadWrite(name)
	return f.wrap(file, err, name)
}

func (f *faultyFS) Remove(name string) error {
	if err := f.inj.MaybeError(OpRemove, name); err != nil {
		return err
	}
	return f.inner.Remove(name)
}

func (f *faultyFS) Rename(oldname, newname string) error {
	if err := f.inj.MaybeError(OpRename, oldname); err != nil {
		return err
	}
	return f.inner.Rename(oldname, newname)
}

func (f *faultyFS) MkdirAll(dir string, perm os.FileMode) error {
	if err := f.inj.MaybeError(OpMkdirAll, dir); err != nil {
		return err
	}
	return f.inner.MkdirAll(dir, perm)
}

func (f *faultyFS) List(dir string) ([]string, error) {
	if err := f.inj.MaybeError(OpList, dir); err != nil {
		return nil, err
	}
	return f.inner.List(dir)
}

func (f *faultyFS) Stat(name string) (os.FileInfo, error) {
	if err := f.inj.MaybeError(OpStat, name); err != nil {
		return nil, err
	}
	return f.inner.Stat(name)
}

func (f *faultyFS) SyncDir(dir string) error {
	if err := f.inj.MaybeError(OpSyncDir, dir); err != nil {
		return err
	}
	return f.inner.SyncDir(dir)
}

func (f *faultyFS) Lock(name string) (io.Closer, error) {
	if err := f.inj.MaybeError(OpLock, name); err != nil {
		return nil, err
	}
	return f.inner.Lock(name)
}

func (f *faultyFS) PathJoin(elem ...string) string { return f.inner.PathJoin(elem...) }

type faultyFile struct {
	inner File
	inj   Injector
	name  string
}

func (f *faultyFile) Read(p []byte) (int, error) {
	if err := f.inj.MaybeError(OpRead, f.name); err != nil {
		return 0, err
	}
	return f.inner.Read(p)
}

func (f *faultyFile) ReadAt(p []byte, off int64) (int, error) {
	if err := f.inj.MaybeError(OpRead, f.name); err != nil {
		return 0, err
	}
	return f.inner.ReadAt(p, off)
}

func (f *faultyFile) Write(p []byte) (int, error) {
	err := f.inj.MaybeError(OpWrite, f.name)
	if err == nil {
		return f.inner.Write(p)
	}
	pw, ok := f.inj.(PartialWriter)
	if !ok || len(p) == 0 {
		return 0, err
	}
	n := min(max(pw.PartialWriteLen(f.name, len(p)), 0), len(p)-1)
	if n == 0 {
		return 0, err
	}
	written, werr := f.inner.Write(p[:n])
	return written, errors.Join(err, werr)
}

func (f *faultyFile) Close() error { return f.inner.Close() }

func (f *faultyFile) Sync() error {
	if err := f.inj.MaybeError(OpSync, f.name); err != nil {
		return err
	}
	return f.inner.Sync()
}

func (f *faultyFile) Truncate(size int64) error {
	if err := f.inj.MaybeError(OpTruncate, f.name); err != nil {
		return err
	}
	return f.inner.Truncate(size)
}

func (f *faultyFile) Stat() (os.FileInfo, error) {
	if err := f.inj.MaybeError(OpStat, f.name); err != nil {
		return nil, err
	}
	return f.inner.Stat()
}
