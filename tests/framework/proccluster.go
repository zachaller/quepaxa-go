package framework

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/zachaller/quepaxa-go/client"
	"github.com/zachaller/quepaxa-go/qpb"
)

var (
	buildOnce sync.Once
	buildDir  string
	buildErr  error
)

// BuildBinaries builds quepaxa-kv with the failpoints tag (once per test
// binary) and returns the directory holding it.
func BuildBinaries(t testing.TB) string {
	t.Helper()
	buildOnce.Do(func() {
		buildDir, buildErr = os.MkdirTemp("", "quepaxa-e2e-bin")
		if buildErr != nil {
			return
		}
		_, file, _, _ := runtime.Caller(0)
		root := filepath.Join(filepath.Dir(file), "..", "..")
		cmd := exec.Command("go", "build", "-tags", "failpoints", "-o", buildDir, "./cmd/quepaxa-kv")
		cmd.Dir = root
		var out bytes.Buffer
		cmd.Stdout, cmd.Stderr = &out, &out
		if err := cmd.Run(); err != nil {
			buildErr = fmt.Errorf("building binaries: %v\n%s", err, out.String())
		}
	})
	if buildErr != nil {
		t.Fatal(buildErr)
	}
	return buildDir
}

func freePort(t testing.TB) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
}

// ProcOptions configures a multi-process cluster.
type ProcOptions struct {
	Members       int
	SnapshotEvery uint64 // default 500
	Seed          uint64
}

type proc struct {
	id       qpb.ReplicaID
	dir      string
	peer     string // real peer listen address
	clientEP string
	proxy    *Proxy
	cmd      *exec.Cmd
	exited   chan struct{}
	exitErr  error
	paused   bool
	logFile  *os.File
}

// Proc is a cluster of quepaxa-kv processes. Peer traffic goes through the
// fault proxy.
type Proc struct {
	t       testing.TB
	opts    ProcOptions
	bin     string
	net     *Network
	logs    string
	mu      sync.Mutex
	procs   map[qpb.ReplicaID]*proc
	initial string
	clients []*client.Client
}

// StartProc starts a bootstrapped multi-process cluster.
func StartProc(t testing.TB, opts ProcOptions) *Proc {
	t.Helper()
	if opts.SnapshotEvery == 0 {
		opts.SnapshotEvery = 500
	}
	c := &Proc{t: t, opts: opts, bin: filepath.Join(BuildBinaries(t), "quepaxa-kv"), net: NewNetwork(opts.Seed), logs: ArtifactsDir(t), procs: map[qpb.ReplicaID]*proc{}}
	var parts []string
	for i := 1; i <= opts.Members; i++ {
		id := qpb.ReplicaID(i)
		p := &proc{id: id, dir: filepath.Join(t.TempDir(), fmt.Sprintf("data%d", i)), peer: freePort(t), clientEP: "http://" + freePort(t)}
		px, err := c.net.AddProxy(id, p.peer)
		if err != nil {
			t.Fatal(err)
		}
		p.proxy = px
		c.procs[id] = p
		parts = append(parts, fmt.Sprintf("%d=%s", id, px.Addr()))
	}
	c.initial = strings.Join(parts, ",")
	t.Cleanup(c.Close)
	for _, id := range c.ids() {
		if err := c.start(c.procs[id]); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range c.ids() {
		c.waitHealthy(c.procs[id], 20*time.Second)
	}
	return c
}

func (c *Proc) ids() []qpb.ReplicaID {
	c.mu.Lock()
	defer c.mu.Unlock()
	var ids []qpb.ReplicaID
	for id := range c.procs {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

func (c *Proc) start(p *proc) error {
	f, err := os.OpenFile(filepath.Join(c.logs, fmt.Sprintf("replica-%d.log", p.id)), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	cmd := exec.Command(c.bin,
		"--id", strconv.FormatUint(uint64(p.id), 10), "--cluster-id", "1", "--data-dir", p.dir,
		"--listen-peer", p.peer, "--advertise-peer", p.proxy.Addr(),
		"--listen-client", strings.TrimPrefix(p.clientEP, "http://"),
		"--initial-cluster", c.initial, "--alpha", "16", "--tick", "2ms",
		"--snapshot-every", strconv.FormatUint(c.opts.SnapshotEvery, 10),
		"--request-timeout", "5s", "--log-level", "info")
	cmd.Stdout, cmd.Stderr = f, f
	if err := cmd.Start(); err != nil {
		f.Close()
		return err
	}
	p.cmd, p.exited, p.logFile, p.paused = cmd, make(chan struct{}), f, false
	go func(p *proc, cmd *exec.Cmd, exited chan struct{}) {
		err := cmd.Wait()
		c.mu.Lock()
		p.exitErr = err
		c.mu.Unlock()
		close(exited)
	}(p, cmd, p.exited)
	return nil
}

func (c *Proc) waitHealthy(p *proc, timeout time.Duration) {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		resp, err := http.Get(p.clientEP + "/healthz")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == 200 {
				return
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatalf("replica %d not healthy after %v", p.id, timeout)
}

// Net implements Cluster.
func (c *Proc) Net() *Network { return c.net }

// Endpoints implements Cluster.
func (c *Proc) Endpoints() []string {
	var eps []string
	for _, id := range c.ids() {
		eps = append(eps, c.procs[id].clientEP)
	}
	return eps
}

// Endpoint returns one replica's client URL.
func (c *Proc) Endpoint(id qpb.ReplicaID) string { return c.procs[id].clientEP }

// Running implements Cluster: started, not exited (paused counts).
func (c *Proc) Running() []qpb.ReplicaID {
	var ids []qpb.ReplicaID
	for _, id := range c.ids() {
		if c.alive(c.procs[id]) {
			ids = append(ids, id)
		}
	}
	return ids
}

func (c *Proc) alive(p *proc) bool {
	if p.cmd == nil {
		return false
	}
	select {
	case <-p.exited:
		return false
	default:
		return true
	}
}

// Crash implements Cluster with SIGKILL.
func (c *Proc) Crash(id qpb.ReplicaID) error {
	p := c.procs[id]
	if !c.alive(p) {
		return fmt.Errorf("replica %d is not running", id)
	}
	if p.paused {
		_ = p.cmd.Process.Signal(syscall.SIGCONT)
	}
	_ = p.cmd.Process.Kill()
	<-p.exited
	return nil
}

// WaitExit waits until a replica exits on its own (for example at a
// failpoint) and reports whether it did.
func (c *Proc) WaitExit(id qpb.ReplicaID, timeout time.Duration) bool {
	select {
	case <-c.procs[id].exited:
		return true
	case <-time.After(timeout):
		return false
	}
}

// Restart implements Cluster.
func (c *Proc) Restart(id qpb.ReplicaID) error {
	p := c.procs[id]
	if c.alive(p) {
		return fmt.Errorf("replica %d is running", id)
	}
	if p.logFile != nil {
		_ = p.logFile.Close()
	}
	return c.start(p)
}

// Pause stops a replica with SIGSTOP.
func (c *Proc) Pause(id qpb.ReplicaID) {
	p := c.procs[id]
	if c.alive(p) && !p.paused {
		_ = p.cmd.Process.Signal(syscall.SIGSTOP)
		p.paused = true
	}
}

// Resume continues a paused replica.
func (c *Proc) Resume(id qpb.ReplicaID) {
	p := c.procs[id]
	if c.alive(p) && p.paused {
		_ = p.cmd.Process.Signal(syscall.SIGCONT)
		p.paused = false
	}
}

// Client returns a client for every endpoint.
func (c *Proc) Client() *client.Client {
	cl, err := client.New(client.Config{Endpoints: c.Endpoints(), AttemptTimeout: 2 * time.Second})
	if err != nil {
		c.t.Fatal(err)
	}
	return cl
}

// SetFailpoint arms a failpoint on a replica.
func (c *Proc) SetFailpoint(id qpb.ReplicaID, name, spec string) error {
	cl := c.Client()
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return cl.SetFailpoint(ctx, c.procs[id].clientEP, name, spec)
}

type rangeResp struct {
	Keys   []string `json:"keys"`
	Values [][]byte `json:"values"`
}

// WaitConverged waits until all running replicas report the same applied
// index and identical key-value contents.
func (c *Proc) WaitConverged(timeout time.Duration) error {
	cl := c.Client()
	defer cl.Close()
	deadline := time.Now().Add(timeout)
	var last string
	for time.Now().Before(deadline) {
		ok := true
		var refApplied uint64
		var ref []byte
		for i, id := range c.Running() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			st, err := cl.StatusOf(ctx, c.procs[id].clientEP)
			cancel()
			if err != nil {
				ok, last = false, fmt.Sprintf("replica %d: %v", id, err)
				break
			}
			resp, err := http.Get(c.procs[id].clientEP + "/v1/range?consistency=serializable")
			if err != nil {
				ok, last = false, err.Error()
				break
			}
			var rr rangeResp
			err = json.NewDecoder(resp.Body).Decode(&rr)
			resp.Body.Close()
			if err != nil {
				ok, last = false, err.Error()
				break
			}
			b, _ := json.Marshal(rr)
			if i == 0 {
				refApplied, ref = st.Applied, b
				continue
			}
			if st.Applied != refApplied || !bytes.Equal(b, ref) {
				ok, last = false, fmt.Sprintf("replica %d applied %d, reference %d", id, st.Applied, refApplied)
				break
			}
		}
		if ok {
			return nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	return fmt.Errorf("cluster did not converge: %s", last)
}

// Close kills every replica and proxy.
func (c *Proc) Close() {
	for _, id := range c.ids() {
		p := c.procs[id]
		if c.alive(p) {
			if p.paused {
				_ = p.cmd.Process.Signal(syscall.SIGCONT)
			}
			_ = p.cmd.Process.Signal(syscall.SIGTERM)
			select {
			case <-p.exited:
			case <-time.After(5 * time.Second):
				_ = p.cmd.Process.Kill()
				<-p.exited
			}
		}
		if p.logFile != nil {
			_ = p.logFile.Close()
		}
		p.proxy.Close()
	}
}
