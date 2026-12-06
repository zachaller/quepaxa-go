package vfs

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
)

func newRand(seed uint64) *rand.Rand { return rand.New(rand.NewPCG(seed, 1)) }

func exists(t *testing.T, fsys FS, name string) bool {
	t.Helper()
	_, err := fsys.Stat(name)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		t.Fatal(err)
	}
	return err == nil
}

// writeNoSync creates name, writes data, and closes without any sync.
func writeNoSync(t *testing.T, fsys FS, name string, data []byte) {
	t.Helper()
	f, err := fsys.Create(name)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestMemCrashUnsyncedDataLost(t *testing.T) {
	m := NewMem()
	mustWriteFile(t, m, "/f", []byte("durable"))
	if err := m.SyncDir("/"); err != nil {
		t.Fatal(err)
	}
	f, err := m.OpenReadWrite("/f")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("-volatile")); err != nil {
		t.Fatal(err)
	}
	c := m.CrashClone(CrashOptions{})
	if got := readFile(t, c, "/f"); string(got) != "durable" {
		t.Fatalf("after crash = %q", got)
	}
	// The original is unaffected and still usable.
	if got := readFile(t, m, "/f"); string(got) != "durable-volatile" {
		t.Fatalf("original = %q", got)
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	c = m.CrashClone(CrashOptions{})
	if got := readFile(t, c, "/f"); string(got) != "durable-volatile" {
		t.Fatalf("after sync+crash = %q", got)
	}
	// The clone is independent of the original.
	mustWriteFile(t, c, "/f", []byte("clone"))
	if got := readFile(t, m, "/f"); string(got) != "durable-volatile" {
		t.Fatalf("original modified through clone: %q", got)
	}
}

func TestMemCrashNewFileNeedsSyncDir(t *testing.T) {
	m := NewMem()
	mustWriteFile(t, m, "/f", []byte("x")) // file synced, dir not
	if exists(t, m.CrashClone(CrashOptions{}), "/f") {
		t.Fatal("file survived without SyncDir")
	}
	if err := m.SyncDir("/"); err != nil {
		t.Fatal(err)
	}
	if got := readFile(t, m.CrashClone(CrashOptions{}), "/f"); string(got) != "x" {
		t.Fatalf("got %q", got)
	}
}

func TestMemCrashSyncDirWithoutFileSync(t *testing.T) {
	m := NewMem()
	writeNoSync(t, m, "/f", []byte("data"))
	if err := m.SyncDir("/"); err != nil {
		t.Fatal(err)
	}
	c := m.CrashClone(CrashOptions{})
	if got := readFile(t, c, "/f"); len(got) != 0 {
		t.Fatalf("unsynced data survived: %q", got)
	}
}

func TestMemCrashRemoveAndRename(t *testing.T) {
	m := NewMem()
	mustWriteFile(t, m, "/a", []byte("A"))
	mustWriteFile(t, m, "/b", []byte("B"))
	if err := m.SyncDir("/"); err != nil {
		t.Fatal(err)
	}
	if err := m.Remove("/a"); err != nil {
		t.Fatal(err)
	}
	if !exists(t, m.CrashClone(CrashOptions{}), "/a") {
		t.Fatal("unsynced remove was durable")
	}
	if err := m.SyncDir("/"); err != nil {
		t.Fatal(err)
	}
	if exists(t, m.CrashClone(CrashOptions{}), "/a") {
		t.Fatal("synced remove was lost")
	}

	mustWriteFile(t, m, "/tmp", []byte("new"))
	if err := m.Rename("/tmp", "/b"); err != nil {
		t.Fatal(err)
	}
	c := m.CrashClone(CrashOptions{})
	if got := readFile(t, c, "/b"); string(got) != "B" {
		t.Fatalf("unsynced rename: b = %q", got)
	}
	if exists(t, c, "/tmp") {
		t.Fatal("unsynced create survived")
	}
	if err := m.SyncDir("/"); err != nil {
		t.Fatal(err)
	}
	c = m.CrashClone(CrashOptions{})
	if got := readFile(t, c, "/b"); string(got) != "new" {
		t.Fatalf("synced rename: b = %q", got)
	}
	if exists(t, c, "/tmp") {
		t.Fatal("rename source survived")
	}
}

func TestMemCrashCrossDirRename(t *testing.T) {
	for _, syncDir := range []string{"/x", "/y"} {
		m := NewMem()
		if err := m.MkdirAll("/x", 0o755); err != nil {
			t.Fatal(err)
		}
		if err := m.MkdirAll("/y", 0o755); err != nil {
			t.Fatal(err)
		}
		mustWriteFile(t, m, "/x/f", []byte("F"))
		if err := m.SyncDir("/"); err != nil {
			t.Fatal(err)
		}
		if err := m.SyncDir("/x"); err != nil {
			t.Fatal(err)
		}
		if err := m.Rename("/x/f", "/y/g"); err != nil {
			t.Fatal(err)
		}
		if err := m.SyncDir(syncDir); err != nil {
			t.Fatal(err)
		}
		c := m.CrashClone(CrashOptions{})
		if exists(t, c, "/x/f") || !exists(t, c, "/y/g") {
			t.Fatalf("sync %s: rename not durable", syncDir)
		}
	}
}

func TestMemCrashDependentOpsCommitTogether(t *testing.T) {
	// Create in /x, then rename into /y; syncing only /y must also commit
	// the create so that the durable namespace has no duplicate entries.
	m := NewMem()
	for _, d := range []string{"/x", "/y"} {
		if err := m.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := m.SyncDir("/"); err != nil {
		t.Fatal(err)
	}
	mustWriteFile(t, m, "/x/f", []byte("F"))
	if err := m.Rename("/x/f", "/y/f"); err != nil {
		t.Fatal(err)
	}
	if err := m.SyncDir("/y"); err != nil {
		t.Fatal(err)
	}
	for seed := range uint64(20) {
		c := m.CrashClone(CrashOptions{Rand: newRand(seed)})
		if exists(t, c, "/x/f") || !exists(t, c, "/y/f") {
			t.Fatalf("seed %d: unexpected namespace", seed)
		}
	}
}

func TestMemCrashOrphanedByUnsyncedMkdir(t *testing.T) {
	m := NewMem()
	if err := m.MkdirAll("/d/e", 0o755); err != nil {
		t.Fatal(err)
	}
	mustWriteFile(t, m, "/d/e/f", []byte("x"))
	if err := m.SyncDir("/d/e"); err != nil {
		t.Fatal(err)
	}
	c := m.CrashClone(CrashOptions{})
	if exists(t, c, "/d") || exists(t, c, "/d/e/f") {
		t.Fatal("entries under an unsynced directory survived")
	}
	if err := m.SyncDir("/"); err != nil {
		t.Fatal(err)
	}
	if err := m.SyncDir("/d"); err != nil {
		t.Fatal(err)
	}
	if !exists(t, m.CrashClone(CrashOptions{}), "/d/e/f") {
		t.Fatal("file lost after syncing all ancestors")
	}
}

func TestMemCrashDirRename(t *testing.T) {
	m := NewMem()
	if err := m.MkdirAll("/a/b", 0o755); err != nil {
		t.Fatal(err)
	}
	mustWriteFile(t, m, "/a/b/f", []byte("x"))
	for _, d := range []string{"/", "/a", "/a/b"} {
		if err := m.SyncDir(d); err != nil {
			t.Fatal(err)
		}
	}
	if err := m.Rename("/a", "/z"); err != nil {
		t.Fatal(err)
	}
	if got := readFile(t, m, "/z/b/f"); string(got) != "x" {
		t.Fatalf("got %q", got)
	}
	if exists(t, m.CrashClone(CrashOptions{}), "/z/b/f") {
		t.Fatal("unsynced directory rename durable")
	}
	if err := m.SyncDir("/"); err != nil {
		t.Fatal(err)
	}
	c := m.CrashClone(CrashOptions{})
	if !exists(t, c, "/z/b/f") || exists(t, c, "/a") {
		t.Fatal("synced directory rename not durable")
	}
}

func TestMemCreateTruncateIsDataOp(t *testing.T) {
	m := NewMem()
	mustWriteFile(t, m, "/f", []byte("old"))
	if err := m.SyncDir("/"); err != nil {
		t.Fatal(err)
	}
	f, err := m.Create("/f") // truncates; not synced
	if err != nil {
		t.Fatal(err)
	}
	if got := readFile(t, m.CrashClone(CrashOptions{}), "/f"); string(got) != "old" {
		t.Fatalf("unsynced truncation durable: %q", got)
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	if got := readFile(t, m.CrashClone(CrashOptions{}), "/f"); len(got) != 0 {
		t.Fatalf("synced truncation lost: %q", got)
	}
}

// TestMemCrashRandomPrefix checks that with a generator the crash outcome
// is always the durable content plus a prefix of the unsynced appends, and
// that all outcomes occur.
func TestMemCrashRandomPrefix(t *testing.T) {
	m := NewMem()
	mustWriteFile(t, m, "/f", []byte("synced|"))
	if err := m.SyncDir("/"); err != nil {
		t.Fatal(err)
	}
	f, err := m.OpenReadWrite("/f")
	if err != nil {
		t.Fatal(err)
	}
	full := []byte("synced|0123456789")
	if _, err := f.Write(full[7:]); err != nil {
		t.Fatal(err)
	}
	seen := map[int]bool{}
	for seed := range uint64(500) {
		got := readFile(t, m.CrashClone(CrashOptions{Rand: newRand(seed)}), "/f")
		if !bytes.HasPrefix(full, got) || len(got) < 7 {
			t.Fatalf("seed %d: %q is not durable+prefix", seed, got)
		}
		seen[len(got)] = true
	}
	for n := 7; n <= len(full); n++ {
		if !seen[n] {
			t.Errorf("length %d never produced", n)
		}
	}
}

func TestMemCrashTornWrites(t *testing.T) {
	m := NewMem()
	synced := bytes.Repeat([]byte{'s'}, 700)
	mustWriteFile(t, m, "/f", synced)
	if err := m.SyncDir("/"); err != nil {
		t.Fatal(err)
	}
	f, err := m.OpenReadWrite("/f")
	if err != nil {
		t.Fatal(err)
	}
	unsynced := bytes.Repeat([]byte{'u'}, 2000)
	if _, err := f.Write(unsynced); err != nil {
		t.Fatal(err)
	}
	full := append(slices.Clone(synced), unsynced...)
	torn := 0
	for seed := range uint64(500) {
		got := readFile(t, m.CrashClone(CrashOptions{Rand: newRand(seed), TornWrites: true, SectorSize: 256}), "/f")
		if len(got) < len(synced) || len(got) > len(full) || !bytes.Equal(got[:len(synced)], synced) {
			t.Fatalf("seed %d: synced data damaged (len %d)", seed, len(got))
		}
		if bytes.Equal(got, full[:len(got)]) {
			continue
		}
		torn++
		// The corruption is a suffix confined to the last sector.
		i := 0
		for got[i] == full[i] {
			i++
		}
		lastSector := (len(got) - 1) / 256 * 256
		if i < lastSector {
			t.Fatalf("seed %d: corruption at %d before last sector %d", seed, i, lastSector)
		}
	}
	if torn == 0 {
		t.Fatal("no torn writes produced")
	}
}

func TestMemCrashTruncatedBelowSynced(t *testing.T) {
	m := NewMem()
	mustWriteFile(t, m, "/f", []byte("hello world"))
	if err := m.SyncDir("/"); err != nil {
		t.Fatal(err)
	}
	f, err := m.OpenReadWrite("/f")
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Truncate(5); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("XYZ")); err != nil {
		t.Fatal(err)
	}
	outcomes := map[string]bool{}
	for seed := range uint64(200) {
		got := string(readFile(t, m.CrashClone(CrashOptions{Rand: newRand(seed)}), "/f"))
		switch got {
		case "hello world", "hello", "helloX", "helloXY", "helloXYZ":
			outcomes[got] = true
		default:
			t.Fatalf("seed %d: unexpected content %q", seed, got)
		}
	}
	if len(outcomes) != 5 {
		t.Fatalf("outcomes = %v", outcomes)
	}
	if got := readFile(t, m.CrashClone(CrashOptions{}), "/f"); string(got) != "hello world" {
		t.Fatalf("deterministic crash = %q", got)
	}
}

// TestMemCrashDirOpsPrefix checks that unsynced namespace operations
// survive as an in-order prefix.
func TestMemCrashDirOpsPrefix(t *testing.T) {
	m := NewMem()
	names := []string{"/a", "/b", "/c", "/d"}
	for _, n := range names {
		mustWriteFile(t, m, n, []byte(n))
	}
	seen := map[int]bool{}
	for seed := range uint64(300) {
		c := m.CrashClone(CrashOptions{Rand: newRand(seed)})
		got, err := c.List("/")
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(got, []string{"a", "b", "c", "d"}[:len(got)]) {
			t.Fatalf("seed %d: %v is not a prefix", seed, got)
		}
		seen[len(got)] = true
	}
	if len(seen) != len(names)+1 {
		t.Fatalf("prefix lengths seen: %v", seen)
	}
}

func dump(t *testing.T, m *MemFS) string {
	t.Helper()
	var buf bytes.Buffer
	var walk func(dir string)
	walk = func(dir string) {
		names, err := m.List(dir)
		if err != nil {
			t.Fatal(err)
		}
		for _, n := range names {
			p := m.PathJoin(dir, n)
			fi, err := m.Stat(p)
			if err != nil {
				t.Fatal(err)
			}
			if fi.IsDir() {
				fmt.Fprintf(&buf, "%s/\n", p)
				walk(p)
				continue
			}
			fmt.Fprintf(&buf, "%s=%x\n", p, readFile(t, m, p))
		}
	}
	walk("/")
	return buf.String()
}

func TestMemCrashDeterministic(t *testing.T) {
	m := NewMem()
	if err := m.MkdirAll("/d", 0o755); err != nil {
		t.Fatal(err)
	}
	for i := range 10 {
		f, err := m.Create(fmt.Sprintf("/d/%d", i))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write(bytes.Repeat([]byte{byte(i)}, 1000+i)); err != nil {
			t.Fatal(err)
		}
		if i%2 == 0 {
			if err := f.Sync(); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := f.Write(bytes.Repeat([]byte{0xff}, 900)); err != nil {
			t.Fatal(err)
		}
		if i == 4 {
			if err := m.SyncDir("/d"); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := m.SyncDir("/"); err != nil {
		t.Fatal(err)
	}
	opts := func() CrashOptions { return CrashOptions{Rand: newRand(42), TornWrites: true} }
	a, b := dump(t, m.CrashClone(opts())), dump(t, m.CrashClone(opts()))
	if a != b {
		t.Fatal("CrashClone is not deterministic")
	}
	if c := dump(t, m.CrashClone(CrashOptions{Rand: newRand(43), TornWrites: true})); c == a {
		t.Log("different seeds produced the same state (possible but unlikely)")
	}
}

func TestMemCrashCloneReleasesLocks(t *testing.T) {
	m := NewMem()
	l, err := m.Lock("/LOCK")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if err := m.SyncDir("/"); err != nil {
		t.Fatal(err)
	}
	c := m.CrashClone(CrashOptions{})
	l2, err := c.Lock("/LOCK")
	if err != nil {
		t.Fatalf("lock held in clone: %v", err)
	}
	_ = l2.Close()
	if _, err := m.Lock("/LOCK"); !errors.Is(err, ErrLocked) {
		t.Fatalf("original lock released: %v", err)
	}
}

func TestMemErrors(t *testing.T) {
	m := NewMem()
	if err := m.MkdirAll("/d", 0o755); err != nil {
		t.Fatal(err)
	}
	mustWriteFile(t, m, "/f", nil)
	mustWriteFile(t, m, "/d/g", nil)
	if err := m.MkdirAll("/e", 0o755); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name string
		err  error
	}{
		{"open dir", func() error { _, err := m.Open("/d"); return err }()},
		{"openrw dir", func() error { _, err := m.OpenReadWrite("/d"); return err }()},
		{"create under file", func() error { _, err := m.Create("/f/x"); return err }()},
		{"remove root", m.Remove("/")},
		{"rename missing", m.Rename("/nope", "/x")},
		{"rename root", m.Rename("/", "/x")},
		{"rename to missing dir", m.Rename("/f", "/nodir/f")},
		{"rename under file", m.Rename("/f", "/f/x")},
		{"rename dir into itself", m.Rename("/d", "/d/sub")},
		{"rename file over dir", m.Rename("/f", "/e")},
		{"rename dir over file", m.Rename("/e", "/f")},
		{"rename dir over non-empty dir", m.Rename("/e", "/d")},
		{"list file", func() error { _, err := m.List("/f"); return err }()},
		{"syncdir file", m.SyncDir("/f")},
		{"lock dir", func() error { _, err := m.Lock("/d"); return err }()},
		{"lock in missing dir", func() error { _, err := m.Lock("/nodir/LOCK"); return err }()},
		{"stat missing", func() error { _, err := m.Stat("/nope"); return err }()},
	}
	for _, c := range cases {
		if c.err == nil {
			t.Errorf("%s: expected error", c.name)
		}
	}
	if err := m.Rename("/f", "/f"); err != nil {
		t.Errorf("rename to self: %v", err)
	}
	if err := m.Rename("/e", "/e2"); err != nil {
		t.Errorf("rename empty dir: %v", err)
	}
	f, err := m.Create("/h")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.ReadAt(make([]byte, 1), -1); err == nil {
		t.Error("negative ReadAt offset accepted")
	}
	if err := f.Truncate(-1); err == nil {
		t.Error("negative Truncate accepted")
	}
	if n, err := f.Read(nil); n != 0 || err != nil {
		t.Errorf("empty Read at EOF = %d, %v", n, err)
	}
	if _, err := f.Read(make([]byte, 1)); err != io.EOF {
		t.Errorf("Read at EOF = %v", err)
	}
}

func TestMemFileSurvivesRemove(t *testing.T) {
	m := NewMem()
	f, err := m.Create("/f")
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Remove("/f"); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("abc")); err != nil {
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	if exists(t, m, "/f") {
		t.Fatal("removed file visible")
	}
}

func TestMemConcurrent(t *testing.T) {
	m := NewMem()
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			name := fmt.Sprintf("/f%d", g)
			f, err := m.Create(name)
			if err != nil {
				t.Error(err)
				return
			}
			defer f.Close()
			for i := range 200 {
				if _, err := f.Write([]byte{byte(i)}); err != nil {
					t.Error(err)
					return
				}
				if i%10 == 0 {
					if err := f.Sync(); err != nil {
						t.Error(err)
					}
					if err := m.SyncDir("/"); err != nil {
						t.Error(err)
					}
				}
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := range 50 {
			c := m.CrashClone(CrashOptions{Rand: newRand(uint64(i)), TornWrites: true})
			if _, err := c.List("/"); err != nil {
				t.Error(err)
			}
		}
	}()
	wg.Wait()
}
