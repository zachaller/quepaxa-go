package tcp

import (
	"net"
	"sync"
	"testing"
	"time"

	"github.com/zachaller/quepaxa-go/qpb"
)

type sink struct {
	mu   sync.Mutex
	msgs []qpb.Message
}

func (s *sink) handle(m qpb.Message) { s.mu.Lock(); s.msgs = append(s.msgs, m); s.mu.Unlock() }
func (s *sink) len() int             { s.mu.Lock(); defer s.mu.Unlock(); return len(s.msgs) }

func newT(t *testing.T, id qpb.ReplicaID, cluster uint64, s *sink) *Transport {
	t.Helper()
	tr, err := New(Config{ID: id, ClusterID: cluster, Listen: "127.0.0.1:0", Handler: s.handle})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tr.Close() })
	return tr
}

func waitFor(t *testing.T, f func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !f() {
		if time.Now().After(deadline) {
			t.Fatal("timed out")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestDelivery(t *testing.T) {
	var s1, s2 sink
	a := newT(t, 1, 9, &s1)
	b := newT(t, 2, 9, &s2)
	a.SetPeers(map[qpb.ReplicaID]string{2: b.Addr().String()})
	b.SetPeers(map[qpb.ReplicaID]string{1: a.Addr().String()})
	var msgs []qpb.Message
	for i := range 1000 {
		msgs = append(msgs, qpb.Message{Type: qpb.MsgHeartbeat, From: 1, To: 2, Commit: uint64(i)})
	}
	a.Send(msgs)
	b.Send([]qpb.Message{{Type: qpb.MsgHeartbeat, From: 2, To: 1, Commit: 5}})
	waitFor(t, func() bool { return s2.len() == 1000 && s1.len() == 1 })
	s2.mu.Lock()
	for i, m := range s2.msgs {
		if m.Commit != uint64(i) || m.From != 1 {
			t.Fatalf("message %d out of order or corrupt: %v", i, m)
		}
	}
	s2.mu.Unlock()
}

func TestReconnect(t *testing.T) {
	var s1, s2 sink
	a := newT(t, 1, 9, &s1)
	b := newT(t, 2, 9, &s2)
	addr := b.Addr().String()
	a.SetPeers(map[qpb.ReplicaID]string{2: addr})
	a.Send([]qpb.Message{{Type: qpb.MsgHeartbeat, From: 1, To: 2}})
	waitFor(t, func() bool { return s2.len() == 1 })
	_ = b.Close()
	// Restart the peer on the same address; the sender reconnects.
	var s3 sink
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Skip("cannot rebind address:", err)
	}
	c, err := New(Config{ID: 2, ClusterID: 9, Listener: ln, Handler: s3.handle})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	waitFor(t, func() bool {
		a.Send([]qpb.Message{{Type: qpb.MsgHeartbeat, From: 1, To: 2}})
		time.Sleep(5 * time.Millisecond)
		return s3.len() > 0
	})
}

func TestRefusesWrongCluster(t *testing.T) {
	var s1, s2 sink
	a := newT(t, 1, 9, &s1)
	b := newT(t, 2, 10, &s2)
	a.SetPeers(map[qpb.ReplicaID]string{2: b.Addr().String()})
	for range 20 {
		a.Send([]qpb.Message{{Type: qpb.MsgHeartbeat, From: 1, To: 2}})
		time.Sleep(2 * time.Millisecond)
	}
	if s2.len() != 0 {
		t.Fatal("accepted a message from another cluster")
	}
}

func TestRefusesSpoofedSender(t *testing.T) {
	var s1, s2 sink
	a := newT(t, 1, 9, &s1)
	b := newT(t, 2, 9, &s2)
	a.SetPeers(map[qpb.ReplicaID]string{2: b.Addr().String()})
	a.Send([]qpb.Message{{Type: qpb.MsgHeartbeat, From: 3, To: 2}, {Type: qpb.MsgHeartbeat, From: 1, To: 2}})
	time.Sleep(50 * time.Millisecond)
	s2.mu.Lock()
	defer s2.mu.Unlock()
	for _, m := range s2.msgs {
		if m.From != 1 {
			t.Fatalf("accepted spoofed message %v", m)
		}
	}
}
