// Package framework holds the shared pieces of the robustness and
// end-to-end suites: a fault-injecting peer proxy, cluster launchers,
// client traffic that records a history, a Porcupine model of the KV store
// and validation with reports.
package framework

import (
	"encoding/binary"
	"io"
	"math/rand/v2"
	"net"
	"sync"
	"time"

	"github.com/zachaller/quepaxa-go/qpb"
)

// Network is a set of proxies, one in front of each replica's peer
// listener, sharing one rule table. Each inbound peer connection starts
// with the transport handshake, from which the proxy learns the sender, so
// rules apply per directed link.
type Network struct {
	mu      sync.Mutex
	rng     *rand.Rand
	blocked map[[2]qpb.ReplicaID]bool
	delay   map[[2]qpb.ReplicaID]time.Duration
	jitter  time.Duration
	// cutRate is the probability per forwarded chunk of cutting the
	// connection (the transport reconnects).
	cutRate float64
	proxies map[qpb.ReplicaID]*Proxy
	// resolve maps a handshake's sender to the ID rules use (see
	// SetResolver).
	resolve func(qpb.ReplicaID) qpb.ReplicaID
}

// SetResolver makes rules apply to f(sender) instead of the sender's
// member ID: the ephemeral harness keys rules by pod, whose member IDs
// change with every process start.
func (n *Network) SetResolver(f func(qpb.ReplicaID) qpb.ReplicaID) {
	n.mu.Lock()
	n.resolve = f
	n.mu.Unlock()
}

// NewNetwork returns an empty network.
func NewNetwork(seed uint64) *Network {
	return &Network{rng: rand.New(rand.NewPCG(seed, seed^0xabcdef)), blocked: map[[2]qpb.ReplicaID]bool{}, delay: map[[2]qpb.ReplicaID]time.Duration{}, proxies: map[qpb.ReplicaID]*Proxy{}}
}

// Block drops all traffic from one replica to another.
func (n *Network) Block(from, to qpb.ReplicaID) {
	n.mu.Lock()
	n.blocked[[2]qpb.ReplicaID{from, to}] = true
	n.mu.Unlock()
}

// Isolate blocks traffic between id and every other replica.
func (n *Network) Isolate(id qpb.ReplicaID) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for o := range n.proxies {
		if o != id {
			n.blocked[[2]qpb.ReplicaID{id, o}] = true
			n.blocked[[2]qpb.ReplicaID{o, id}] = true
		}
	}
	// Links to replicas without a proxy yet are blocked through a wildcard.
	n.blocked[[2]qpb.ReplicaID{id, qpb.None}] = true
	n.blocked[[2]qpb.ReplicaID{qpb.None, id}] = true
}

// Partition splits the replicas into groups that cannot talk to each other.
func (n *Network) Partition(groups ...[]qpb.ReplicaID) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for i, g := range groups {
		for j, h := range groups {
			if i == j {
				continue
			}
			for _, a := range g {
				for _, b := range h {
					n.blocked[[2]qpb.ReplicaID{a, b}] = true
				}
			}
		}
	}
}

// SetDelay delays traffic on every link by d plus up to jitter.
func (n *Network) SetDelay(d, jitter time.Duration) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.delay[[2]qpb.ReplicaID{}] = d
	n.jitter = jitter
}

// SetCutRate makes the proxy cut connections at random.
func (n *Network) SetCutRate(p float64) { n.mu.Lock(); n.cutRate = p; n.mu.Unlock() }

// Heal removes every fault.
func (n *Network) Heal() {
	n.mu.Lock()
	defer n.mu.Unlock()
	clear(n.blocked)
	clear(n.delay)
	n.jitter, n.cutRate = 0, 0
}

func (n *Network) isBlocked(from, to qpb.ReplicaID) bool {
	n.mu.Lock()
	resolve := n.resolve
	n.mu.Unlock()
	if resolve != nil {
		from = resolve(from)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.blocked[[2]qpb.ReplicaID{from, to}] || n.blocked[[2]qpb.ReplicaID{from, qpb.None}] || n.blocked[[2]qpb.ReplicaID{qpb.None, to}]
}

func (n *Network) linkDelay() time.Duration {
	n.mu.Lock()
	defer n.mu.Unlock()
	d := n.delay[[2]qpb.ReplicaID{}]
	if n.jitter > 0 {
		d += time.Duration(n.rng.Int64N(int64(n.jitter)))
	}
	return d
}

func (n *Network) cut() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.cutRate > 0 && n.rng.Float64() < n.cutRate
}

// Proxy forwards peer connections to one replica.
type Proxy struct {
	net    *Network
	id     qpb.ReplicaID
	ln     net.Listener
	mu     sync.Mutex
	target string
	conns  map[net.Conn]struct{}
	done   chan struct{}
	wg     sync.WaitGroup
}

// AddProxy starts a proxy for replica id listening on a fresh loopback port
// and forwarding to target (which may be set later).
func (n *Network) AddProxy(id qpb.ReplicaID, target string) (*Proxy, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	p := &Proxy{net: n, id: id, ln: ln, target: target, conns: map[net.Conn]struct{}{}, done: make(chan struct{})}
	n.mu.Lock()
	n.proxies[id] = p
	n.mu.Unlock()
	p.wg.Add(1)
	go p.accept()
	return p, nil
}

// Addr is the address peers should use for this replica.
func (p *Proxy) Addr() string { return p.ln.Addr().String() }

// SetTarget changes where connections are forwarded (after a restart on a
// new port) and drops current connections.
func (p *Proxy) SetTarget(t string) {
	p.mu.Lock()
	p.target = t
	for c := range p.conns {
		_ = c.Close()
	}
	p.mu.Unlock()
}

// Close stops the proxy.
func (p *Proxy) Close() {
	close(p.done)
	_ = p.ln.Close()
	p.mu.Lock()
	for c := range p.conns {
		_ = c.Close()
	}
	p.mu.Unlock()
	p.wg.Wait()
}

func (p *Proxy) track(c net.Conn) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	select {
	case <-p.done:
		return false
	default:
	}
	p.conns[c] = struct{}{}
	return true
}

func (p *Proxy) untrack(c net.Conn) {
	p.mu.Lock()
	delete(p.conns, c)
	p.mu.Unlock()
	_ = c.Close()
}

func (p *Proxy) accept() {
	defer p.wg.Done()
	for {
		c, err := p.ln.Accept()
		if err != nil {
			return
		}
		if !p.track(c) {
			_ = c.Close()
			return
		}
		p.wg.Add(1)
		go p.serve(c)
	}
}

// helloSize is the fixed prefix of the transport handshake that names the
// sender (magic, cluster, sender, recipient); the rest of the handshake is
// forwarded with the stream.
const helloSize = 28

func (p *Proxy) serve(in net.Conn) {
	defer p.wg.Done()
	defer p.untrack(in)
	var hello [helloSize]byte
	if _, err := io.ReadFull(in, hello[:]); err != nil {
		return
	}
	from := qpb.ReplicaID(binary.BigEndian.Uint64(hello[12:]))
	p.mu.Lock()
	target := p.target
	p.mu.Unlock()
	if target == "" {
		return
	}
	out, err := net.DialTimeout("tcp", target, time.Second)
	if err != nil {
		return
	}
	if !p.track(out) {
		_ = out.Close()
		return
	}
	defer p.untrack(out)
	if _, err := out.Write(hello[:]); err != nil {
		return
	}
	// Peer connections are one-way (sender to receiver); still drain the
	// reverse direction so nothing blocks.
	go func() { _, _ = io.Copy(io.Discard, out) }()
	type chunk struct {
		b  []byte
		at time.Time
	}
	ch := make(chan chunk, 1024)
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		defer close(ch)
		buf := make([]byte, 32<<10)
		for {
			n, err := in.Read(buf)
			if n > 0 {
				select {
				case ch <- chunk{b: append([]byte(nil), buf[:n]...), at: time.Now()}:
				case <-stop:
					return
				}
			}
			if err != nil {
				return
			}
		}
	}()
	for c := range ch {
		if p.net.cut() {
			return
		}
		if p.net.isBlocked(from, p.id) {
			// Blackhole: the sender believes it delivered. Once a link is
			// blocked the stream is unusable (frames were lost), so cut it
			// and let the transport reconnect after the fault heals.
			return
		}
		if d := p.net.linkDelay(); d > 0 {
			if wait := time.Until(c.at.Add(d)); wait > 0 {
				time.Sleep(wait)
			}
		}
		if _, err := out.Write(c.b); err != nil {
			return
		}
	}
}
