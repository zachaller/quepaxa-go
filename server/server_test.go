package server_test

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	quepaxa "github.com/zachaller/quepaxa-go"
	"github.com/zachaller/quepaxa-go/client"
	"github.com/zachaller/quepaxa-go/qpb"
	"github.com/zachaller/quepaxa-go/server"
	"github.com/zachaller/quepaxa-go/vfs"
)

type member struct {
	id       qpb.ReplicaID
	fs       vfs.FS
	peerAddr string
	srv      *server.Server
	ep       string
}

func listen(t *testing.T) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return ln
}

func (m *member) start(t *testing.T, initial, join map[qpb.ReplicaID]string, pln net.Listener) {
	t.Helper()
	if pln == nil {
		var err error
		if pln, err = net.Listen("tcp", m.peerAddr); err != nil {
			t.Fatal(err)
		}
	}
	srv, err := server.Start(server.Config{
		ID: m.id, ClusterID: 42, DataDir: "/data", FS: m.fs,
		PeerListener: pln, PeerAdvertise: m.peerAddr, ClientListener: listen(t),
		InitialCluster: initial, Join: join, Alpha: 16,
		TickInterval: 2 * time.Millisecond, SnapshotEvery: 200,
		Core: quepaxa.Config{Window: 16},
	})
	if err != nil {
		t.Fatal(err)
	}
	m.srv = srv
	m.ep = "http://" + srv.ClientAddr().String()
}

func startCluster(t *testing.T, n int) ([]*member, map[qpb.ReplicaID]string) {
	t.Helper()
	initial := map[qpb.ReplicaID]string{}
	var ms []*member
	var lns []net.Listener
	for i := 1; i <= n; i++ {
		ln := listen(t)
		lns = append(lns, ln)
		m := &member{id: qpb.ReplicaID(i), fs: vfs.NewMem(), peerAddr: ln.Addr().String()}
		initial[m.id] = m.peerAddr
		ms = append(ms, m)
	}
	for i, m := range ms {
		m.start(t, initial, nil, lns[i])
	}
	t.Cleanup(func() {
		for _, m := range ms {
			if m.srv != nil {
				m.srv.Stop()
			}
		}
	})
	return ms, initial
}

func endpoints(ms []*member) []string {
	var eps []string
	for _, m := range ms {
		if m.srv != nil {
			eps = append(eps, m.ep)
		}
	}
	return eps
}

func TestClusterKV(t *testing.T) {
	ms, initial := startCluster(t, 3)
	c, err := client.New(client.Config{Endpoints: endpoints(ms)})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	if _, err := c.Put(ctx, "a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	r, err := c.Get(ctx, "a")
	if err != nil || !r.Found || string(r.Value) != "1" {
		t.Fatal(r, err)
	}
	r, err = c.CompareAndSwap(ctx, "a", []byte("1"), true, []byte("2"))
	if err != nil || !r.Succeeded {
		t.Fatal(r, err)
	}
	r, err = c.CompareAndSwap(ctx, "a", []byte("1"), true, []byte("3"))
	if err != nil || r.Succeeded {
		t.Fatal(r, err)
	}
	for i := range 300 {
		if _, err := c.Put(ctx, fmt.Sprintf("k%03d", i), []byte(fmt.Sprint(i))); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := c.Delete(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	// Every replica serves linearizable reads.
	for _, m := range ms {
		mc, _ := client.New(client.Config{Endpoints: []string{m.ep}})
		r, err := mc.Get(ctx, "k299")
		if err != nil || string(r.Value) != "299" {
			t.Fatalf("replica %d: %v %v", m.id, r, err)
		}
		if r, _ := mc.Get(ctx, "a"); r.Found {
			t.Fatalf("replica %d: deleted key found", m.id)
		}
	}

	// Restart replica 2: it recovers from its WAL and snapshot.
	ms[1].srv.Stop()
	ms[1].srv = nil
	if _, err := c.Put(ctx, "during", []byte("x")); err != nil {
		t.Fatal(err)
	}
	ms[1].start(t, initial, nil, nil)
	mc, _ := client.New(client.Config{Endpoints: []string{ms[1].ep}})
	if r, err := mc.Get(ctx, "during"); err != nil || string(r.Value) != "x" {
		t.Fatal(r, err)
	}
	if r, err := mc.Get(ctx, "k100"); err != nil || string(r.Value) != "100" {
		t.Fatal(r, err)
	}

	// Metrics and health.
	for _, path := range []string{"/metrics", "/healthz", "/v1/status"} {
		resp, err := http.Get(ms[0].ep + path)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != 200 {
			t.Fatalf("%s: %d %s", path, resp.StatusCode, b)
		}
		if path == "/metrics" && !strings.Contains(string(b), "quepaxa_proposals_total") {
			t.Fatal("metrics missing")
		}
	}
}

func TestReplaceMember(t *testing.T) {
	ms, initial := startCluster(t, 3)
	c, _ := client.New(client.Config{Endpoints: endpoints(ms)})
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	for i := range 50 {
		if _, err := c.Put(ctx, fmt.Sprint(i), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	// Add replica 4 as a learner, start it, wait for it to catch up.
	ln := listen(t)
	m4 := &member{id: 4, fs: vfs.NewMem(), peerAddr: ln.Addr().String()}
	if _, err := c.AddLearner(ctx, 4, m4.peerAddr); err != nil {
		t.Fatal(err)
	}
	// A learner that is not running cannot be promoted.
	pctx, pcancel := context.WithTimeout(ctx, time.Second)
	_, err := c.Promote(pctx, 4)
	pcancel()
	if err == nil || !strings.Contains(err.Error(), "learner_not_ready") {
		t.Fatalf("promoting a learner that never started: %v", err)
	}
	m4.start(t, nil, initial, ln)
	ms = append(ms, m4)
	waitFor(t, func() bool {
		st, err := c.StatusOf(ctx, m4.ep)
		return err == nil && st.DurableCommit >= 50
	})
	if _, err := c.Promote(ctx, 4); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Remove(ctx, 1); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool {
		ok, err := c.SafeToDecommission(ctx, 1)
		return err == nil && ok
	})
	ms[0].srv.Stop()
	ms[0].srv = nil
	c2, _ := client.New(client.Config{Endpoints: endpoints(ms)})
	if _, err := c2.Put(ctx, "after", []byte("y")); err != nil {
		t.Fatal(err)
	}
	mem, err := c2.Members(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(mem) != 3 {
		t.Fatalf("members: %+v", mem)
	}
	m4c, _ := client.New(client.Config{Endpoints: []string{m4.ep}})
	if r, err := m4c.Get(ctx, "after"); err != nil || string(r.Value) != "y" {
		t.Fatal(r, err)
	}
	// Bad requests are reported, not retried forever.
	if _, err := c2.Promote(ctx, 99); err == nil {
		t.Fatal("promoting an unknown member succeeded")
	}
}

func waitFor(t *testing.T, f func() bool) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for !f() {
		if time.Now().After(deadline) {
			t.Fatal("timed out")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
