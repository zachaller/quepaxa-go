package vfs

import (
	"errors"
	"io"
	"os"
)

// File is an open file handle returned by an FS.
//
// Writes are sequential: a File returned by FS.Create writes from offset 0
// onwards, and a File returned by FS.OpenReadWrite always appends at the end
// of the file (O_APPEND semantics), including after a Truncate. Read reads
// sequentially from offset 0; ReadAt reads at an absolute offset and does
// not affect the Read offset.
//
// Data written to a File is not durable until Sync returns nil. A File is not
// required to be safe for concurrent use by multiple goroutines, except that
// the implementations in this package are.
type File interface {
	io.Reader
	io.ReaderAt
	io.Writer
	io.Closer

	// Sync flushes the file's data and metadata (including its size) to
	// stable storage. It does not make the file's directory entry durable;
	// use FS.SyncDir on the parent directory for that.
	Sync() error

	// Truncate changes the size of the file. It does not change the write
	// position of a File opened in append mode (writes still go to the new
	// end of file).
	Truncate(size int64) error

	// Stat returns the file's metadata. At least Size, Name, Mode and IsDir
	// are meaningful.
	Stat() (os.FileInfo, error)
}

// FS is a filesystem abstraction. All paths are interpreted by the
// implementation; use PathJoin to build them.
//
// Durability contract (which MemFS enforces and which real POSIX
// filesystems provide at a minimum):
//   - File contents are durable only after File.Sync returns nil.
//   - Namespace operations (Create of a new file, Rename, Remove, and
//     directory creation by MkdirAll) are durable only after SyncDir of the
//     affected parent directory (both parents for a cross-directory rename)
//     returns nil.
type FS interface {
	// Create creates the named file, truncating it if it already exists. The
	// returned File is opened read-write, positioned at offset 0. The parent
	// directory must exist.
	Create(name string) (File, error)

	// Open opens the named file read-only.
	Open(name string) (File, error)

	// OpenReadWrite opens an existing file for reading and writing. Writes
	// always append at the current end of the file.
	OpenReadWrite(name string) (File, error)

	// Remove removes the named file or empty directory.
	Remove(name string) error

	// Rename atomically renames oldname to newname, replacing newname if it
	// exists and is a file.
	Rename(oldname, newname string) error

	// MkdirAll creates the directory dir along with any missing parents.
	MkdirAll(dir string, perm os.FileMode) error

	// List returns the base names of the entries of dir, sorted.
	List(dir string) ([]string, error)

	// Stat returns metadata for the named file or directory.
	Stat(name string) (os.FileInfo, error)

	// SyncDir makes namespace operations performed in dir durable.
	SyncDir(dir string) error

	// Lock acquires an exclusive lock identified by the named file, creating
	// the file if necessary. It fails with an error wrapping ErrLocked if the
	// lock is already held (by this or, for the OS implementation, another
	// process). Closing the returned io.Closer releases the lock.
	Lock(name string) (io.Closer, error)

	// PathJoin joins path elements using the FS's separator.
	PathJoin(elem ...string) string
}

// ErrLocked is returned (wrapped) by FS.Lock when the lock is already held.
var ErrLocked = errors.New("vfs: lock already held")
