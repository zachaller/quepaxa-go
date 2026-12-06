package vfs

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"math/rand/v2"
	"os"
	"path"
	"slices"
	"strings"
	"sync"
	"time"
)

// Errors returned (wrapped in *fs.PathError) by MemFS. The OS
// implementation returns the platform's native errors instead; callers
// should only rely on errors.Is(err, fs.ErrNotExist) / fs.ErrExist and
// ErrLocked being portable.
var (
	errIsDir      = errors.New("is a directory")
	errNotDir     = errors.New("not a directory")
	errNotEmpty   = errors.New("directory not empty")
	errReadOnly   = errors.New("file not opened for writing")
	errInvalidArg = errors.New("invalid argument")
)

// MemFS is an in-memory FS that models power loss precisely. It is intended
// for tests: CrashClone returns the state the filesystem would be found in
// after a power failure at the current instant.
//
// The durability model is the minimal one POSIX guarantees:
//
//   - Each file has a durable (synced) content, updated only by File.Sync.
//     Everything written since the last Sync is volatile.
//   - Namespace operations (creating a new file, creating a directory,
//     Remove, Rename) are volatile until SyncDir is called on the parent
//     directory of the affected entry (either parent, for a cross-directory
//     rename; a rename is committed atomically). Committing an operation also
//     commits earlier pending operations on the same path, so that the
//     durable namespace is always the result of applying operations in
//     their original order.
//   - An entry whose parent directory is not durable is lost in a crash.
//
// Truncating an existing file with Create is a data operation, not a
// namespace operation: it is durable after File.Sync.
//
// File handles remain usable after the file is removed or renamed, as on
// Unix. MemFS and its Files are safe for concurrent use. A single mutex
// serialises all operations; MemFS is not designed for performance.
type MemFS struct {
	mu      sync.Mutex
	nodes   map[string]*memNode // current namespace: clean absolute path -> node
	durable map[string]*memNode // durable namespace
	pending []dirOp             // namespace operations not yet durable, in order
	locks   map[string]bool
}

// NewMem returns an empty in-memory filesystem containing only the root
// directory "/". Relative paths are interpreted relative to the root.
func NewMem() *MemFS {
	root := &memNode{isDir: true, modTime: time.Now()}
	return &MemFS{
		nodes:   map[string]*memNode{"/": root},
		durable: map[string]*memNode{"/": root},
		locks:   map[string]bool{},
	}
}

// memNode is an inode: a directory or a regular file.
type memNode struct {
	isDir   bool
	modTime time.Time

	// File contents. data is the current (volatile) content. The durable
	// content is snap if hasSnap is set, and data[:syncedLen] otherwise:
	// as long as only appends happen after a Sync, the durable content is a
	// prefix of data and no copy is needed. Before any mutation of bytes
	// below syncedLen (overwrite or truncation) the durable content is
	// copied into snap.
	data      []byte
	syncedLen int
	snap      []byte
	hasSnap   bool
}

func (n *memNode) durableData() []byte {
	if n.hasSnap {
		return n.snap
	}
	return n.data[:n.syncedLen]
}

// preserveDurable must be called before mutating any byte below syncedLen.
func (n *memNode) preserveDurable() {
	if !n.hasSnap {
		n.snap = slices.Clone(n.data[:n.syncedLen])
		n.hasSnap = true
	}
}

func (n *memNode) sync() {
	n.syncedLen = len(n.data)
	n.snap = nil
	n.hasSnap = false
}

// resize sets len(n.data) to size, zero-filling any extension.
func (n *memNode) resize(size int) {
	if size < n.syncedLen {
		n.preserveDurable()
	}
	if size <= len(n.data) {
		n.data = n.data[:size]
		return
	}
	if size > cap(n.data) {
		nd := make([]byte, len(n.data), max(size, 2*cap(n.data)))
		copy(nd, n.data)
		n.data = nd
	}
	old := len(n.data)
	n.data = n.data[:size]
	clear(n.data[old:]) // the backing array may hold stale bytes from before a truncation
}

func (n *memNode) writeAt(p []byte, off int) {
	if off < n.syncedLen {
		n.preserveDurable()
	}
	if end := off + len(p); end > len(n.data) {
		n.resize(end)
	}
	copy(n.data[off:], p)
	n.modTime = time.Now()
}

type dirOpKind uint8

const (
	dirOpCreate dirOpKind = iota // new file entry
	dirOpMkdir
	dirOpRemove
	dirOpRename
)

type dirOp struct {
	kind    dirOpKind
	path    string // affected entry (old name for a rename)
	newPath string // rename only
	node    *memNode
}

func (o *dirOp) touchesDir(dir string) bool {
	return path.Dir(o.path) == dir || (o.kind == dirOpRename && path.Dir(o.newPath) == dir)
}

func (o *dirOp) sharesPath(p *dirOp) bool {
	if o.path == p.path {
		return true
	}
	if o.kind == dirOpRename && (o.newPath == p.path || (p.kind == dirOpRename && o.newPath == p.newPath)) {
		return true
	}
	return p.kind == dirOpRename && p.newPath == o.path
}

// apply applies a namespace operation to a namespace map.
func (o *dirOp) apply(ns map[string]*memNode) {
	switch o.kind {
	case dirOpCreate, dirOpMkdir:
		ns[o.path] = o.node
	case dirOpRemove:
		delete(ns, o.path)
	case dirOpRename:
		moveEntry(ns, o.path, o.newPath)
	}
}

// moveEntry renames oldp to newp in ns, moving the subtree of a directory.
func moveEntry(ns map[string]*memNode, oldp, newp string) {
	n, ok := ns[oldp]
	if !ok {
		return
	}
	delete(ns, oldp)
	ns[newp] = n
	if !n.isDir {
		return
	}
	prefix := oldp + "/"
	for p, c := range ns {
		if strings.HasPrefix(p, prefix) {
			delete(ns, p)
			ns[newp+"/"+p[len(prefix):]] = c
		}
	}
}

func memClean(name string) string { return path.Clean("/" + name) }

func pathErr(op, name string, err error) error {
	return &fs.PathError{Op: op, Path: name, Err: err}
}

// hasChildrenLocked reports whether directory p has entries in the current
// namespace.
func (m *MemFS) hasChildrenLocked(p string) bool {
	prefix := p + "/"
	if p == "/" {
		prefix = "/"
	}
	for q := range m.nodes {
		if q != p && strings.HasPrefix(q, prefix) {
			return true
		}
	}
	return false
}

// parentDirLocked checks that the parent directory of p exists.
func (m *MemFS) parentDirLocked(op, name, p string) error {
	parent, ok := m.nodes[path.Dir(p)]
	if !ok {
		return pathErr(op, name, fs.ErrNotExist)
	}
	if !parent.isDir {
		return pathErr(op, name, errNotDir)
	}
	return nil
}

// createLocked creates or truncates the regular file p.
func (m *MemFS) createLocked(op, name, p string) (*memNode, error) {
	if n, ok := m.nodes[p]; ok {
		if n.isDir {
			return nil, pathErr(op, name, errIsDir)
		}
		n.resize(0)
		n.modTime = time.Now()
		return n, nil
	}
	if err := m.parentDirLocked(op, name, p); err != nil {
		return nil, err
	}
	n := &memNode{modTime: time.Now()}
	m.nodes[p] = n
	m.pending = append(m.pending, dirOp{kind: dirOpCreate, path: p, node: n})
	return n, nil
}

// Create implements FS.
func (m *MemFS) Create(name string) (File, error) {
	p := memClean(name)
	m.mu.Lock()
	defer m.mu.Unlock()
	n, err := m.createLocked("create", name, p)
	if err != nil {
		return nil, err
	}
	return &memFile{fs: m, name: p, node: n, writable: true}, nil
}

func (m *MemFS) openLocked(name string) (*memNode, string, error) {
	p := memClean(name)
	n, ok := m.nodes[p]
	if !ok {
		return nil, p, pathErr("open", name, fs.ErrNotExist)
	}
	if n.isDir {
		return nil, p, pathErr("open", name, errIsDir)
	}
	return n, p, nil
}

// Open implements FS.
func (m *MemFS) Open(name string) (File, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	n, p, err := m.openLocked(name)
	if err != nil {
		return nil, err
	}
	return &memFile{fs: m, name: p, node: n}, nil
}

// OpenReadWrite implements FS.
func (m *MemFS) OpenReadWrite(name string) (File, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	n, p, err := m.openLocked(name)
	if err != nil {
		return nil, err
	}
	return &memFile{fs: m, name: p, node: n, writable: true, append: true}, nil
}

// Remove implements FS.
func (m *MemFS) Remove(name string) error {
	p := memClean(name)
	m.mu.Lock()
	defer m.mu.Unlock()
	n, ok := m.nodes[p]
	if !ok {
		return pathErr("remove", name, fs.ErrNotExist)
	}
	if p == "/" {
		return pathErr("remove", name, errInvalidArg)
	}
	if n.isDir && m.hasChildrenLocked(p) {
		return pathErr("remove", name, errNotEmpty)
	}
	delete(m.nodes, p)
	m.pending = append(m.pending, dirOp{kind: dirOpRemove, path: p, node: n})
	return nil
}

// Rename implements FS.
func (m *MemFS) Rename(oldname, newname string) error {
	op, np := memClean(oldname), memClean(newname)
	m.mu.Lock()
	defer m.mu.Unlock()
	errf := func(err error) error {
		return &os.LinkError{Op: "rename", Old: oldname, New: newname, Err: err}
	}
	n, ok := m.nodes[op]
	if !ok {
		return errf(fs.ErrNotExist)
	}
	if op == "/" || np == "/" {
		return errf(errInvalidArg)
	}
	if op == np {
		return nil
	}
	if parent, ok := m.nodes[path.Dir(np)]; !ok {
		return errf(fs.ErrNotExist)
	} else if !parent.isDir {
		return errf(errNotDir)
	}
	if n.isDir && strings.HasPrefix(np, op+"/") {
		return errf(errInvalidArg)
	}
	if dst, ok := m.nodes[np]; ok {
		switch {
		case dst.isDir && !n.isDir:
			return errf(errIsDir)
		case !dst.isDir && n.isDir:
			return errf(errNotDir)
		case dst.isDir && m.hasChildrenLocked(np):
			return errf(errNotEmpty)
		}
	}
	moveEntry(m.nodes, op, np)
	m.pending = append(m.pending, dirOp{kind: dirOpRename, path: op, newPath: np, node: n})
	return nil
}

// MkdirAll implements FS. perm is ignored.
func (m *MemFS) MkdirAll(dir string, perm os.FileMode) error {
	p := memClean(dir)
	m.mu.Lock()
	defer m.mu.Unlock()
	var missing []string
	for q := p; ; q = path.Dir(q) {
		if n, ok := m.nodes[q]; ok {
			if !n.isDir {
				return pathErr("mkdir", dir, errNotDir)
			}
			break
		}
		missing = append(missing, q)
	}
	for _, q := range slices.Backward(missing) {
		n := &memNode{isDir: true, modTime: time.Now()}
		m.nodes[q] = n
		m.pending = append(m.pending, dirOp{kind: dirOpMkdir, path: q, node: n})
	}
	return nil
}

// List implements FS.
func (m *MemFS) List(dir string) ([]string, error) {
	p := memClean(dir)
	m.mu.Lock()
	defer m.mu.Unlock()
	n, ok := m.nodes[p]
	if !ok {
		return nil, pathErr("open", dir, fs.ErrNotExist)
	}
	if !n.isDir {
		return nil, pathErr("readdir", dir, errNotDir)
	}
	var names []string
	for q := range m.nodes {
		if q != "/" && path.Dir(q) == p {
			names = append(names, path.Base(q))
		}
	}
	slices.Sort(names)
	return names, nil
}

// Stat implements FS.
func (m *MemFS) Stat(name string) (os.FileInfo, error) {
	p := memClean(name)
	m.mu.Lock()
	defer m.mu.Unlock()
	n, ok := m.nodes[p]
	if !ok {
		return nil, pathErr("stat", name, fs.ErrNotExist)
	}
	return n.info(p), nil
}

// SyncDir implements FS. It makes all pending namespace operations whose
// parent directory is dir durable, together with earlier pending operations
// on the same paths.
func (m *MemFS) SyncDir(dir string) error {
	p := memClean(dir)
	m.mu.Lock()
	defer m.mu.Unlock()
	n, ok := m.nodes[p]
	if !ok {
		return pathErr("sync", dir, fs.ErrNotExist)
	}
	if !n.isDir {
		return pathErr("sync", dir, errNotDir)
	}
	sel := make([]bool, len(m.pending))
	last := -1
	for i := range m.pending {
		if m.pending[i].touchesDir(p) {
			sel[i] = true
			last = i
		}
	}
	// Close the selection over earlier operations on the same paths, so the
	// committed operations can be applied in order without reordering
	// dependent operations.
	for changed := true; changed; {
		changed = false
		for j := 0; j < last; j++ {
			if sel[j] {
				continue
			}
			for i := j + 1; i <= last; i++ {
				if sel[i] && m.pending[j].sharesPath(&m.pending[i]) {
					sel[j] = true
					changed = true
					break
				}
			}
		}
	}
	rest := m.pending[:0:0]
	for i := range m.pending {
		if sel[i] {
			m.pending[i].apply(m.durable)
		} else {
			rest = append(rest, m.pending[i])
		}
	}
	m.pending = rest
	return nil
}

type memLock struct {
	once sync.Once
	fs   *MemFS
	path string
}

func (l *memLock) Close() error {
	l.once.Do(func() {
		l.fs.mu.Lock()
		delete(l.fs.locks, l.path)
		l.fs.mu.Unlock()
	})
	return nil
}

// Lock implements FS. The lock is held in memory and does not survive
// CrashClone (a crash kills the process holding it).
func (m *MemFS) Lock(name string) (io.Closer, error) {
	p := memClean(name)
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.locks[p] {
		return nil, fmt.Errorf("lock %s: %w", name, ErrLocked)
	}
	if n, ok := m.nodes[p]; ok {
		if n.isDir {
			return nil, pathErr("lock", name, errIsDir)
		}
	} else if _, err := m.createLocked("lock", name, p); err != nil {
		return nil, err
	}
	m.locks[p] = true
	return &memLock{fs: m, path: p}, nil
}

// PathJoin implements FS using forward slashes.
func (m *MemFS) PathJoin(elem ...string) string { return path.Join(elem...) }

// CrashOptions controls the outcome of MemFS.CrashClone.
type CrashOptions struct {
	// Rand, if non-nil, randomises the outcome of the crash. If nil, the
	// crash keeps exactly the durable state: synced file contents and
	// committed namespace operations.
	//
	// With Rand set, the crash additionally keeps:
	//   - a random prefix of the pending (unsynced) namespace operations,
	//     applied in order;
	//   - for each file, a random prefix of the bytes appended since its
	//     last Sync. If the file was truncated or overwritten below its
	//     synced size since the last Sync, the crash randomly keeps either
	//     the durable content or the current content truncated at the first
	//     differing byte, followed by a random prefix of the remainder.
	//
	// Synced data is never lost or altered. The outcome is a deterministic
	// function of the filesystem state and the Rand state.
	Rand *rand.Rand

	// TornWrites, together with Rand, additionally corrupts (with zeros or
	// random bytes) a random suffix of the last kept sector of unsynced
	// data in some files, modelling a sector or page that was only
	// partially written. Bytes that were synced are never corrupted.
	TornWrites bool

	// SectorSize is the granularity of torn writes. Default 512.
	SectorSize int
}

// CrashClone returns a new MemFS holding the state that would be found
// after a power loss at this instant (see CrashOptions). The receiver is not
// modified and remains usable. The clone holds no locks and its whole state
// is durable.
func (m *MemFS) CrashClone(opts CrashOptions) *MemFS {
	m.mu.Lock()
	defer m.mu.Unlock()
	rng := opts.Rand

	ns := maps.Clone(m.durable)
	if rng != nil && len(m.pending) > 0 {
		k := rng.IntN(len(m.pending) + 1)
		for i := range k {
			m.pending[i].apply(ns)
		}
	}

	// Only entries whose ancestors all survived are reachable.
	paths := slices.Sorted(maps.Keys(ns))
	clone := NewMem()
	root := ns["/"]
	cloned := map[*memNode]*memNode{root: clone.nodes["/"]}
	for _, p := range paths {
		if p == "/" {
			continue
		}
		reachable := true
		for q := path.Dir(p); ; q = path.Dir(q) {
			a, ok := ns[q]
			if !ok || !a.isDir {
				reachable = false
				break
			}
			if q == "/" {
				break
			}
		}
		if !reachable {
			continue
		}
		n := ns[p]
		c, ok := cloned[n]
		if !ok {
			c = &memNode{isDir: n.isDir, modTime: n.modTime}
			if !n.isDir {
				c.data = crashContent(n, opts)
				c.syncedLen = len(c.data)
			}
			cloned[n] = c
		}
		clone.nodes[p] = c
		clone.durable[p] = c
	}
	return clone
}

// crashContent returns the content of file n after a crash.
func crashContent(n *memNode, opts CrashOptions) []byte {
	d := n.durableData()
	rng := opts.Rand
	if rng == nil {
		return slices.Clone(d)
	}
	cur := n.data
	p := len(d)
	if n.hasSnap {
		p = 0
		for p < len(d) && p < len(cur) && d[p] == cur[p] {
			p++
		}
	}
	base := d
	if p < len(d) {
		// The durable region was truncated or overwritten since the last
		// Sync: either nothing of that reached the disk, or the
		// modification did (followed by some of the newer bytes).
		if rng.IntN(2) == 0 {
			return slices.Clone(d)
		}
		base = cur[:p]
	}
	extra := len(cur) - len(base)
	if extra == 0 {
		return slices.Clone(base)
	}
	k := rng.IntN(extra + 1)
	out := make([]byte, len(base)+k)
	copy(out, cur)
	if opts.TornWrites && k > 0 && rng.IntN(2) == 0 {
		sector := opts.SectorSize
		if sector <= 0 {
			sector = 512
		}
		end := len(out)
		start := max((end-1)/sector*sector, len(base))
		from := start + rng.IntN(end-start)
		if rng.IntN(2) == 0 {
			clear(out[from:end])
		} else {
			for i := from; i < end; i++ {
				out[i] = byte(rng.Uint32())
			}
		}
	}
	return out
}

func (n *memNode) info(p string) *memFileInfo {
	fi := &memFileInfo{name: path.Base(p), isDir: n.isDir, modTime: n.modTime}
	if !n.isDir {
		fi.size = int64(len(n.data))
	}
	return fi
}

type memFileInfo struct {
	name    string
	size    int64
	isDir   bool
	modTime time.Time
}

func (fi *memFileInfo) Name() string { return fi.name }
func (fi *memFileInfo) Size() int64  { return fi.size }
func (fi *memFileInfo) Mode() os.FileMode {
	if fi.isDir {
		return os.ModeDir | 0o755
	}
	return 0o644
}
func (fi *memFileInfo) ModTime() time.Time { return fi.modTime }
func (fi *memFileInfo) IsDir() bool        { return fi.isDir }
func (fi *memFileInfo) Sys() any           { return nil }

// memFile is a handle on a memNode. Like an *os.File, reads and writes
// share one offset; in append mode every write first moves the offset to
// the end of the file.
type memFile struct {
	fs       *MemFS
	name     string
	node     *memNode
	writable bool
	append   bool
	pos      int64
	closed   bool
}

func (f *memFile) Read(p []byte) (int, error) {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.closed {
		return 0, pathErr("read", f.name, os.ErrClosed)
	}
	if f.pos >= int64(len(f.node.data)) {
		if len(p) == 0 {
			return 0, nil
		}
		return 0, io.EOF
	}
	n := copy(p, f.node.data[f.pos:])
	f.pos += int64(n)
	return n, nil
}

func (f *memFile) ReadAt(p []byte, off int64) (int, error) {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.closed {
		return 0, pathErr("read", f.name, os.ErrClosed)
	}
	if off < 0 {
		return 0, pathErr("readat", f.name, errInvalidArg)
	}
	if off >= int64(len(f.node.data)) {
		return 0, io.EOF
	}
	n := copy(p, f.node.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (f *memFile) Write(p []byte) (int, error) {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.closed {
		return 0, pathErr("write", f.name, os.ErrClosed)
	}
	if !f.writable {
		return 0, pathErr("write", f.name, errReadOnly)
	}
	if f.append {
		f.pos = int64(len(f.node.data))
	}
	f.node.writeAt(p, int(f.pos))
	f.pos += int64(len(p))
	return len(p), nil
}

func (f *memFile) Close() error {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.closed {
		return pathErr("close", f.name, os.ErrClosed)
	}
	f.closed = true
	return nil
}

func (f *memFile) Sync() error {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.closed {
		return pathErr("sync", f.name, os.ErrClosed)
	}
	f.node.sync()
	return nil
}

func (f *memFile) Truncate(size int64) error {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.closed {
		return pathErr("truncate", f.name, os.ErrClosed)
	}
	if !f.writable {
		return pathErr("truncate", f.name, errReadOnly)
	}
	if size < 0 || size > int64(^uint(0)>>1) {
		return pathErr("truncate", f.name, errInvalidArg)
	}
	f.node.resize(int(size))
	f.node.modTime = time.Now()
	return nil
}

func (f *memFile) Stat() (os.FileInfo, error) {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.closed {
		return nil, pathErr("stat", f.name, os.ErrClosed)
	}
	return f.node.info(f.name), nil
}
