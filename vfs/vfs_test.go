package vfs

import (
	"bytes"
	"errors"
	"io"
	"io/fs"
	"os"
	"slices"
	"testing"
)

// fsUnderTest returns the implementations that must satisfy the FS
// contract, each with a directory to work in.
func fsUnderTest(t *testing.T) map[string]func(t *testing.T) (FS, string) {
	return map[string]func(t *testing.T) (FS, string){
		"os":  func(t *testing.T) (FS, string) { return Default, t.TempDir() },
		"mem": func(t *testing.T) (FS, string) { return NewMem(), "/work" },
	}
}

func forEachFS(t *testing.T, fn func(t *testing.T, fsys FS, dir string)) {
	for name, mk := range fsUnderTest(t) {
		t.Run(name, func(t *testing.T) {
			fsys, dir := mk(t)
			if err := fsys.MkdirAll(dir, 0o755); err != nil {
				t.Fatal(err)
			}
			fn(t, fsys, dir)
		})
	}
}

func mustWriteFile(t *testing.T, fsys FS, name string, data []byte) {
	t.Helper()
	f, err := fsys.Create(name)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

func readFile(t *testing.T, fsys FS, name string) []byte {
	t.Helper()
	f, err := fsys.Open(name)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	b, err := io.ReadAll(f)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestCreateWriteRead(t *testing.T) {
	forEachFS(t, func(t *testing.T, fsys FS, dir string) {
		name := fsys.PathJoin(dir, "a")
		f, err := fsys.Create(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write([]byte("hello ")); err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write([]byte("world")); err != nil {
			t.Fatal(err)
		}
		fi, err := f.Stat()
		if err != nil {
			t.Fatal(err)
		}
		if fi.Size() != 11 || fi.Name() != "a" || fi.IsDir() {
			t.Fatalf("stat: size=%d name=%q dir=%v", fi.Size(), fi.Name(), fi.IsDir())
		}
		buf := make([]byte, 5)
		if n, err := f.ReadAt(buf, 6); err != nil || n != 5 || string(buf) != "world" {
			t.Fatalf("ReadAt = %d, %v, %q", n, err, buf)
		}
		if n, err := f.ReadAt(buf, 8); !errors.Is(err, io.EOF) || n != 3 {
			t.Fatalf("short ReadAt = %d, %v", n, err)
		}
		if _, err := f.ReadAt(buf, 100); !errors.Is(err, io.EOF) {
			t.Fatalf("ReadAt past EOF = %v", err)
		}
		if err := f.Sync(); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		if got := readFile(t, fsys, name); string(got) != "hello world" {
			t.Fatalf("content = %q", got)
		}
		// Create truncates.
		mustWriteFile(t, fsys, name, []byte("x"))
		if got := readFile(t, fsys, name); string(got) != "x" {
			t.Fatalf("after re-create = %q", got)
		}
		st, err := fsys.Stat(name)
		if err != nil || st.Size() != 1 {
			t.Fatalf("Stat = %v, %v", st, err)
		}
	})
}

func TestOpenErrors(t *testing.T) {
	forEachFS(t, func(t *testing.T, fsys FS, dir string) {
		missing := fsys.PathJoin(dir, "missing")
		if _, err := fsys.Open(missing); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("Open missing: %v", err)
		}
		if _, err := fsys.OpenReadWrite(missing); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("OpenReadWrite missing: %v", err)
		}
		if _, err := fsys.Create(fsys.PathJoin(dir, "nodir", "f")); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("Create in missing dir: %v", err)
		}
		if _, err := fsys.Stat(missing); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("Stat missing: %v", err)
		}
		if _, err := fsys.Create(dir); err == nil {
			t.Fatal("Create on a directory succeeded")
		}
	})
}

func TestReadOnly(t *testing.T) {
	forEachFS(t, func(t *testing.T, fsys FS, dir string) {
		name := fsys.PathJoin(dir, "ro")
		mustWriteFile(t, fsys, name, []byte("abc"))
		f, err := fsys.Open(name)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		if _, err := f.Write([]byte("x")); err == nil {
			t.Fatal("Write on read-only file succeeded")
		}
		if err := f.Truncate(0); err == nil {
			t.Fatal("Truncate on read-only file succeeded")
		}
		b, err := io.ReadAll(f)
		if err != nil || string(b) != "abc" {
			t.Fatalf("ReadAll = %q, %v", b, err)
		}
	})
}

func TestOpenReadWriteAppends(t *testing.T) {
	forEachFS(t, func(t *testing.T, fsys FS, dir string) {
		name := fsys.PathJoin(dir, "log")
		mustWriteFile(t, fsys, name, []byte("0123456789"))
		f, err := fsys.OpenReadWrite(name)
		if err != nil {
			t.Fatal(err)
		}
		head := make([]byte, 3)
		if _, err := io.ReadFull(f, head); err != nil || string(head) != "012" {
			t.Fatalf("read head = %q, %v", head, err)
		}
		if _, err := f.Write([]byte("ab")); err != nil {
			t.Fatal(err)
		}
		if err := f.Truncate(4); err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write([]byte("cd")); err != nil {
			t.Fatal(err)
		}
		if err := f.Sync(); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		if got := readFile(t, fsys, name); string(got) != "0123cd" {
			t.Fatalf("content = %q", got)
		}
	})
}

func TestTruncateExtends(t *testing.T) {
	forEachFS(t, func(t *testing.T, fsys FS, dir string) {
		name := fsys.PathJoin(dir, "t")
		f, err := fsys.Create(name)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		if _, err := f.Write([]byte("abcdef")); err != nil {
			t.Fatal(err)
		}
		if err := f.Truncate(2); err != nil {
			t.Fatal(err)
		}
		if err := f.Truncate(5); err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, 5)
		if _, err := f.ReadAt(buf, 0); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(buf, []byte{'a', 'b', 0, 0, 0}) {
			t.Fatalf("content = %q", buf)
		}
	})
}

func TestClosedFile(t *testing.T) {
	forEachFS(t, func(t *testing.T, fsys FS, dir string) {
		f, err := fsys.Create(fsys.PathJoin(dir, "c"))
		if err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err == nil {
			t.Error("double Close succeeded")
		}
		if _, err := f.Write([]byte("x")); err == nil {
			t.Error("Write after Close succeeded")
		}
		if _, err := f.Read(make([]byte, 1)); err == nil {
			t.Error("Read after Close succeeded")
		}
		if _, err := f.ReadAt(make([]byte, 1), 0); err == nil {
			t.Error("ReadAt after Close succeeded")
		}
		if err := f.Sync(); err == nil {
			t.Error("Sync after Close succeeded")
		}
		if err := f.Truncate(0); err == nil {
			t.Error("Truncate after Close succeeded")
		}
		if _, err := f.Stat(); err == nil {
			t.Error("Stat after Close succeeded")
		}
	})
}

func TestRemoveRename(t *testing.T) {
	forEachFS(t, func(t *testing.T, fsys FS, dir string) {
		a, b := fsys.PathJoin(dir, "a"), fsys.PathJoin(dir, "b")
		mustWriteFile(t, fsys, a, []byte("A"))
		mustWriteFile(t, fsys, b, []byte("B"))
		if err := fsys.Rename(a, b); err != nil {
			t.Fatal(err)
		}
		if got := readFile(t, fsys, b); string(got) != "A" {
			t.Fatalf("b = %q", got)
		}
		if _, err := fsys.Stat(a); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("a still exists: %v", err)
		}
		if err := fsys.Rename(a, b); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("Rename missing: %v", err)
		}
		if err := fsys.Remove(b); err != nil {
			t.Fatal(err)
		}
		if err := fsys.Remove(b); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("Remove missing: %v", err)
		}
		sub := fsys.PathJoin(dir, "sub")
		if err := fsys.MkdirAll(sub, 0o755); err != nil {
			t.Fatal(err)
		}
		mustWriteFile(t, fsys, fsys.PathJoin(sub, "f"), nil)
		if err := fsys.Remove(sub); err == nil {
			t.Fatal("Remove of non-empty directory succeeded")
		}
		if err := fsys.Remove(fsys.PathJoin(sub, "f")); err != nil {
			t.Fatal(err)
		}
		if err := fsys.Remove(sub); err != nil {
			t.Fatal(err)
		}
	})
}

func TestMkdirListStat(t *testing.T) {
	forEachFS(t, func(t *testing.T, fsys FS, dir string) {
		deep := fsys.PathJoin(dir, "x", "y", "z")
		if err := fsys.MkdirAll(deep, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := fsys.MkdirAll(deep, 0o755); err != nil {
			t.Fatalf("MkdirAll not idempotent: %v", err)
		}
		for _, n := range []string{"c", "a", "b"} {
			mustWriteFile(t, fsys, fsys.PathJoin(dir, n), nil)
		}
		names, err := fsys.List(dir)
		if err != nil {
			t.Fatal(err)
		}
		if want := []string{"a", "b", "c", "x"}; !slices.Equal(names, want) {
			t.Fatalf("List = %v, want %v", names, want)
		}
		if _, err := fsys.List(fsys.PathJoin(dir, "missing")); err == nil {
			t.Fatal("List of missing dir succeeded")
		}
		if _, err := fsys.List(fsys.PathJoin(dir, "a")); err == nil {
			t.Fatal("List of a file succeeded")
		}
		if err := fsys.MkdirAll(fsys.PathJoin(dir, "a", "sub"), 0o755); err == nil {
			t.Fatal("MkdirAll through a file succeeded")
		}
		fi, err := fsys.Stat(deep)
		if err != nil || !fi.IsDir() || fi.Name() != "z" || !fi.Mode().IsDir() {
			t.Fatalf("Stat dir = %v, %v", fi, err)
		}
		if err := fsys.SyncDir(dir); err != nil {
			t.Fatal(err)
		}
		if err := fsys.SyncDir(fsys.PathJoin(dir, "missing")); err == nil {
			t.Fatal("SyncDir of missing dir succeeded")
		}
	})
}

func TestLock(t *testing.T) {
	forEachFS(t, func(t *testing.T, fsys FS, dir string) {
		name := fsys.PathJoin(dir, "LOCK")
		l, err := fsys.Lock(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := fsys.Lock(name); !errors.Is(err, ErrLocked) {
			t.Fatalf("second Lock: %v", err)
		}
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}
		if err := l.Close(); err != nil {
			t.Fatalf("second Close: %v", err)
		}
		l2, err := fsys.Lock(name)
		if err != nil {
			t.Fatalf("Lock after release: %v", err)
		}
		if err := l2.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := fsys.Lock(fsys.PathJoin(dir, "nodir", "LOCK")); err == nil {
			t.Fatal("Lock in missing directory succeeded")
		}
	})
}

func TestDefaultSyncDirOnFile(t *testing.T) {
	dir := t.TempDir()
	if err := Default.SyncDir(dir + "/nope"); err == nil {
		t.Fatal("expected error")
	}
	if _, err := Default.List(dir + "/nope"); err == nil {
		t.Fatal("expected error")
	}
}

func TestDefaultOpenErrorsArePathErrors(t *testing.T) {
	_, err := Default.Create(t.TempDir() + "/no/such/dir")
	var pe *os.PathError
	if !errors.As(err, &pe) {
		t.Fatalf("error %v is not a *PathError", err)
	}
}
