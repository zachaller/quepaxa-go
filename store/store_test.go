package store_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/zachaller/quepaxa-go/embed"
	"github.com/zachaller/quepaxa-go/qpb"
	"github.com/zachaller/quepaxa-go/store"
)

type member struct {
	m *embed.Member
	s *store.Store
}

func startCluster(t *testing.T, n int) []*member {
	t.Helper()
	lns := map[qpb.ReplicaID]net.Listener{}
	initial := map[qpb.ReplicaID]string{}
	for i := 1; i <= n; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		lns[qpb.ReplicaID(i)] = ln
		initial[qpb.ReplicaID(i)] = ln.Addr().String()
	}
	var out []*member
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	for i := 1; i <= n; i++ {
		id := qpb.ReplicaID(i)
		s := store.New(store.Options{TickInterval: 20 * time.Millisecond, WatchBuffer: 1 << 14})
		m, err := embed.Start(embed.Config{
			ID: id, ClusterID: 7, Ephemeral: true, InsecurePeers: true,
			PeerListener: lns[id], InitialCluster: initial, StateMachine: s.StateMachine(),
			TickInterval: 2 * time.Millisecond, SnapshotEvery: 50,
		})
		if err != nil {
			t.Fatal(err)
		}
		wg.Add(1)
		go func() { defer wg.Done(); _ = s.Run(ctx, m.Node()) }()
		out = append(out, &member{m: m, s: s})
	}
	t.Cleanup(func() {
		cancel()
		for _, x := range out {
			x.m.Stop()
		}
		wg.Wait()
	})
	// Run attaches each store to its member asynchronously: wait until every
	// store serves a linearizable read, so tests never see ErrNotRunning.
	rctx := tctx(t)
	for _, x := range out {
		eventually(t, "store to serve", func() bool {
			_, _, err := x.s.List(rctx, "")
			return err == nil
		})
	}
	return out
}

func tctx(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func eventually(t *testing.T, what string, f func() bool) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for !f() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestStoreReadsAndCAS(t *testing.T) {
	c := startCluster(t, 3)
	ctx := tctx(t)
	r, err := c[0].s.Put(ctx, "a", []byte("1"), store.When(store.IfAbsent()))
	if err != nil || !r.OK {
		t.Fatalf("create: %+v %v", r, err)
	}
	// A linearizable read at another member sees it.
	kv, ok, _, err := c[2].s.Get(ctx, "a")
	if err != nil || !ok || string(kv.Value) != "1" || kv.Version != r.Version {
		t.Fatalf("get: %+v %v %v", kv, ok, err)
	}
	if r2, err := c[1].s.Put(ctx, "a", []byte("2"), store.When(store.IfVersion(r.Version+1))); err != nil || r2.OK || r2.Version != r.Version {
		t.Fatalf("stale cas: %+v %v", r2, err)
	}
	r3, err := c[1].s.Put(ctx, "a", []byte("2"), store.When(store.IfVersion(r.Version)))
	if err != nil || !r3.OK {
		t.Fatalf("cas: %+v %v", r3, err)
	}
	if kvs, rev, err := c[0].s.List(ctx, ""); err != nil || len(kvs) != 1 || string(kvs[0].Value) != "2" || rev < r3.Rev {
		t.Fatalf("list: %+v %d %v", kvs, rev, err)
	}
	if r, err := c[2].s.Delete(ctx, "a", store.When(store.IfValue([]byte("2")))); err != nil || !r.OK || !r.Found {
		t.Fatalf("delete: %+v %v", r, err)
	}
	if _, ok, _, _ := c[0].s.Get(ctx, "a"); ok {
		t.Fatal("deleted key still visible to a linearizable read")
	}
}

// TestStoreTTL: keys expire on every member, never before their TTL, and a
// touched key outlives its first TTL.
func TestStoreTTL(t *testing.T) {
	c := startCluster(t, 3)
	ctx := tctx(t)
	const ttl = 150 * time.Millisecond
	start := time.Now()
	if _, err := c[0].s.Put(ctx, "short", []byte("x"), store.WithTTL(ttl)); err != nil {
		t.Fatal(err)
	}
	if _, err := c[1].s.Put(ctx, "kept", []byte("y"), store.WithTTL(ttl)); err != nil {
		t.Fatal(err)
	}
	if _, err := c[1].s.Put(ctx, "forever", []byte("z")); err != nil {
		t.Fatal(err)
	}
	stopTouch := make(chan struct{})
	touched := make(chan error, 1)
	go func() {
		for {
			select {
			case <-stopTouch:
				touched <- nil
				return
			case <-time.After(ttl / 3):
			}
			if r, err := c[2].s.Touch(ctx, "kept", ttl); err != nil || !r.OK {
				touched <- fmt.Errorf("touch: %+v %v", r, err)
				return
			}
		}
	}()
	for _, x := range c {
		eventually(t, "expiry", func() bool {
			_, ok, _, err := x.s.Get(ctx, "short", store.Stale())
			return err == nil && !ok
		})
	}
	if lived := time.Since(start); lived < ttl {
		t.Fatalf("key expired after %v, before its TTL %v", lived, ttl)
	}
	time.Sleep(ttl)
	close(stopTouch)
	if err := <-touched; err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"kept", "forever"} {
		if _, ok, _, _ := c[0].s.Get(ctx, key); !ok {
			t.Fatalf("%s expired", key)
		}
	}
	eventually(t, "kept to expire once no longer touched", func() bool {
		_, ok, _, _ := c[0].s.Get(ctx, "kept")
		return !ok
	})
}

// TestWatchReplay: with concurrent writers on every member, each member's
// list followed by its events equals the final state.
func TestWatchReplay(t *testing.T) {
	c := startCluster(t, 3)
	ctx := tctx(t)
	if _, err := c[0].s.Put(ctx, "w/pre", []byte("0")); err != nil {
		t.Fatal(err)
	}
	type view struct {
		mu    sync.Mutex
		state map[string]string
		rev   uint64
	}
	views := make([]*view, len(c))
	wctx, stopWatch := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer stopWatch()
	for i, x := range c {
		kvs, w, err := x.s.ListAndWatch(ctx, "w/")
		if err != nil {
			t.Fatal(err)
		}
		v := &view{state: map[string]string{}, rev: w.Rev()}
		views[i] = v
		for _, kv := range kvs {
			v.state[kv.Key] = string(kv.Value)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				evs, err := w.Next(wctx)
				if errors.Is(err, store.ErrReset) {
					// A member that falls behind installs a snapshot and
					// resets its watchers: list again, as callers must.
					kvs, nw, lerr := x.s.ListAndWatch(wctx, "w/")
					if lerr != nil {
						if !errors.Is(lerr, context.Canceled) {
							t.Errorf("watch %d: relist: %v", i, lerr)
						}
						return
					}
					v.mu.Lock()
					v.state, v.rev, w = map[string]string{}, nw.Rev(), nw
					for _, kv := range kvs {
						v.state[kv.Key] = string(kv.Value)
					}
					v.mu.Unlock()
					continue
				}
				if err != nil {
					if !errors.Is(err, context.Canceled) {
						t.Errorf("watch %d: %v", i, err)
					}
					return
				}
				v.mu.Lock()
				for _, ev := range evs {
					if ev.Rev <= v.rev {
						t.Errorf("watch %d: event rev %d after %d", i, ev.Rev, v.rev)
					}
					switch ev.Type {
					case store.EventPut:
						v.state[ev.Key] = string(ev.Value)
					default:
						delete(v.state, ev.Key)
					}
				}
				v.rev = w.Rev()
				v.mu.Unlock()
			}
		}()
	}
	var writers sync.WaitGroup
	for i, x := range c {
		writers.Add(1)
		go func() {
			defer writers.Done()
			for j := 0; j < 60; j++ {
				key := fmt.Sprintf("w/%d", j%7)
				var err error
				switch j % 4 {
				case 3:
					_, err = x.s.Delete(ctx, key)
				case 2:
					_, err = x.s.Put(ctx, key, []byte(fmt.Sprint(i, j)), store.WithTTL(30*time.Millisecond))
				default:
					_, err = x.s.Put(ctx, key, []byte(fmt.Sprint(i, j)))
				}
				// Under load a result can be compacted before it is read;
				// the write may or may not have applied, which the final
				// comparison does not depend on.
				if err != nil && !errors.Is(err, store.ErrOutcomeUnknown) {
					t.Error(err)
					return
				}
			}
		}()
	}
	writers.Wait()
	// Wait for every TTL to run out, then for each view to reach the end.
	var want map[string]string
	var rev uint64
	eventually(t, "TTLs to run out", func() bool {
		kvs, r, err := c[0].s.List(ctx, "w/")
		if err != nil {
			return false
		}
		want, rev = map[string]string{}, r
		for _, kv := range kvs {
			if kv.TTL {
				return false
			}
			want[kv.Key] = string(kv.Value)
		}
		return true
	})
	for i, v := range views {
		eventually(t, fmt.Sprintf("view %d to reach rev %d", i, rev), func() bool {
			v.mu.Lock()
			defer v.mu.Unlock()
			return v.rev >= rev
		})
		v.mu.Lock()
		got := fmt.Sprint(sorted(v.state))
		v.mu.Unlock()
		if got != fmt.Sprint(sorted(want)) {
			t.Fatalf("member %d: list+events %s != state %v", i, got, sorted(want))
		}
	}
}

func sorted(m map[string]string) []string {
	var out []string
	for k, v := range m {
		out = append(out, k+"="+v)
	}
	sort.Strings(out)
	return out
}

// TestPendingResolves: a write whose context ends before its outcome is
// known returns a PendingError, and Wait then reports the real outcome.
func TestPendingResolves(t *testing.T) {
	c := startCluster(t, 3)
	ctx := tctx(t)
	for i := 0; ; i++ {
		short, cancel := context.WithTimeout(ctx, time.Microsecond)
		_, err := c[1].s.Put(short, "p", []byte(fmt.Sprint(i)))
		cancel()
		var pe *store.PendingError
		if errors.As(err, &pe) {
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("pending error does not wrap the deadline: %v", err)
			}
			r, err := pe.Wait(ctx)
			if err != nil || !r.OK {
				t.Fatalf("wait: %+v %v", r, err)
			}
			kv, ok, _, err := c[0].s.Get(ctx, "p")
			if err != nil || !ok || kv.Version != r.Version {
				t.Fatalf("pending write not visible: %+v %v %v", kv, ok, err)
			}
			return
		}
		if !errors.Is(err, store.ErrNotApplied) || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("attempt %d: %v", i, err)
		}
		if i > 1000 {
			t.Fatal("never got a pending write")
		}
	}
}

// TestNotAppliedAfterRemoval: a removed member's writes fail definitely.
func TestNotAppliedAfterRemoval(t *testing.T) {
	c := startCluster(t, 4)
	ctx := tctx(t)
	if _, err := c[0].m.Remove(ctx, 4); err != nil {
		t.Fatal(err)
	}
	eventually(t, "removal to reach member 4", func() bool { return c[3].m.Node() != nil && removed(ctx, c[3]) })
	if _, err := c[3].s.Put(ctx, "x", []byte("1")); !errors.Is(err, store.ErrNotApplied) {
		t.Fatalf("put at removed member: %v", err)
	}
}

func removed(ctx context.Context, x *member) bool {
	st, err := x.m.Node().Status(ctx)
	if err != nil {
		return false
	}
	_, ok := st.Config.Member(4)
	return !ok
}

func TestNotRunning(t *testing.T) {
	s := store.New(store.Options{})
	if _, err := s.Put(context.Background(), "k", nil); !errors.Is(err, store.ErrNotRunning) {
		t.Fatalf("got %v", err)
	}
}
