package kube

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/zachaller/quepaxa-go/embed"
	"github.com/zachaller/quepaxa-go/kube/internal/testcert"
	"github.com/zachaller/quepaxa-go/membership"
	"github.com/zachaller/quepaxa-go/store"
)

func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port
}

func eventually(t *testing.T, what string, d time.Duration, f func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !f() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestNewOptions(t *testing.T) {
	c := casClient()
	base := Options{Namespace: "ns", PodName: "p", PodUID: "u", PodIP: "127.0.0.1", RecordName: "rec", InsecurePeers: true}
	if _, err := NewWithClient(c, base); err != nil {
		t.Fatal(err)
	}
	o := base
	o.RecordName = ""
	if _, err := NewWithClient(c, o); err == nil || !strings.Contains(err.Error(), "RecordName") {
		t.Fatalf("missing RecordName: %v", err)
	}
	o = base
	o.PodUID = ""
	if _, err := NewWithClient(c, o); err == nil || !strings.Contains(err.Error(), "POD_UID") {
		t.Fatalf("missing pod UID: %v", err)
	}
	t.Setenv("POD_UID", "from-env")
	if _, err := NewWithClient(c, o); err != nil {
		t.Fatalf("pod UID from the environment: %v", err)
	}
	o = base
	o.Voters = 4
	if _, err := NewWithClient(c, o); err == nil {
		t.Fatal("4 voters accepted")
	}
	// Without InsecurePeers, peer TLS files are required.
	o = base
	o.InsecurePeers, o.TLSDir = false, t.TempDir()
	if _, err := NewWithClient(c, o); err == nil || !strings.Contains(err.Error(), "InsecurePeers") {
		t.Fatalf("missing TLS files: %v", err)
	}
	if err := os.WriteFile(filepath.Join(o.TLSDir, "tls.crt"), []byte("junk"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := NewWithClient(c, o); err == nil {
		t.Fatal("junk TLS files accepted")
	}
}

type testPod struct {
	name   string
	m      *Member
	cancel context.CancelFunc
	done   chan struct{}
}

// TestMembersOnFakeAPI runs real members against a fake API server: they
// form a cluster through the ConfigMap, over mutual TLS, serve the store, and survive the
// graceful replacement of every original pod, one at a time, as a rolling
// update does.
func TestMembersOnFakeAPI(t *testing.T) {
	c := casClient()
	ctx := context.Background()
	ca, err := testcert.NewCA()
	if err != nil {
		t.Fatal(err)
	}
	tlsDir := t.TempDir()
	writeTLS(t, tlsDir, ca, ca, DefaultServerName)
	n := 0
	start := func() *testPod {
		n++
		name := fmt.Sprintf("pod-%d", n)
		uid := fmt.Sprintf("uid-%d", n)
		if _, err := c.CoreV1().Pods("ns").Create(ctx, pod(name, uid, corev1.PodRunning), metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		m, err := NewWithClient(c, Options{
			Namespace: "ns", PodName: name, PodUID: uid, PodIP: "127.0.0.1", PeerPort: freePort(t),
			RecordName: "kv", TLSDir: tlsDir, Interval: 50 * time.Millisecond, LeaveTimeout: 4 * time.Second,
			Store: store.Options{TickInterval: 20 * time.Millisecond},
			Embed: func(c *embed.Config) {
				c.TickInterval = 2 * time.Millisecond
				c.AddressGrace = time.Second
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		rctx, cancel := context.WithCancel(ctx)
		p := &testPod{name: name, m: m, cancel: cancel, done: make(chan struct{})}
		go func() { defer close(p.done); _ = m.Start(rctx) }()
		return p
	}
	stop := func(p *testPod) {
		p.cancel()
		select {
		case <-p.done:
		case <-time.After(10 * time.Second):
			t.Fatalf("%s did not leave", p.name)
		}
		if err := c.CoreV1().Pods("ns").Delete(ctx, p.name, metav1.DeleteOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	var pods []*testPod
	t.Cleanup(func() {
		for _, p := range pods {
			p.cancel()
			<-p.done
		}
	})
	readyCount := func() int {
		k := 0
		for _, p := range pods {
			if p.m.Ready() {
				k++
			}
		}
		return k
	}
	for range 4 {
		pods = append(pods, start())
	}
	eventually(t, "4 ready pods", 30*time.Second, func() bool { return readyCount() == 4 })
	for _, p := range pods {
		if err := p.m.ReadyCheck(nil); err != nil {
			t.Fatal(err)
		}
	}
	epoch := pods[0].m.Epoch()
	wctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if _, err := pods[1].m.Store().Put(wctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	// Roll: surge one new pod, wait until it is ready, stop an old one.
	for range 4 {
		pods = append(pods, start())
		eventually(t, "the surge pod to be ready", 30*time.Second, func() bool { return pods[len(pods)-1].m.Ready() })
		old := pods[0]
		pods = pods[1:]
		stop(old)
		eventually(t, "4 ready pods after a replacement", 30*time.Second, func() bool { return readyCount() == 4 })
	}
	for _, p := range pods {
		if e := p.m.Epoch(); e != epoch {
			t.Fatalf("%s: epoch %+v after a graceful rollout, want %+v", p.name, e, epoch)
		}
	}
	kv, ok, _, err := pods[3].m.Store().Get(wctx, "k")
	if err != nil || !ok || string(kv.Value) != "v" {
		t.Fatalf("value lost in the rollout: %+v %v %v", kv, ok, err)
	}
	b, _, err := (&Platform{Client: c, Namespace: "ns", RecordName: "kv"}).LoadRecord(ctx)
	if err != nil {
		t.Fatal(err)
	}
	rec, err := membership.DecodeRecord(b)
	if err != nil {
		t.Fatal(err)
	}
	live := map[string]bool{}
	for _, p := range pods {
		live[p.name] = true
	}
	for _, r := range rec.All() {
		if !live[r.PodName] {
			t.Fatalf("a replaced pod is still registered: %+v", rec)
		}
	}
	if len(rec.Voters) != 3 {
		t.Fatalf("voters after the rollout: %+v", rec.Voters)
	}
}
