// Package memnet is an in-process network for QuePaxa replicas with fault
// injection: message loss, delay, one-way and two-way partitions. Every
// message is passed through the wire codec.
package memnet

import (
	"math/rand/v2"
	"sync"
	"time"

	"github.com/zachaller/quepaxa-go/qpb"
)

// Network connects in-process endpoints.
type Network struct {
	mu       sync.Mutex
	handlers map[qpb.ReplicaID]func(qpb.Message)
	rng      *rand.Rand
	drop     float64
	minDelay time.Duration
	maxDelay time.Duration
	blocked  map[[2]qpb.ReplicaID]bool
	closed   bool
}

// New returns an empty network.
func New(seed uint64) *Network {
	return &Network{handlers: map[qpb.ReplicaID]func(qpb.Message){}, rng: rand.New(rand.NewPCG(seed, seed+1)), blocked: map[[2]qpb.ReplicaID]bool{}}
}

// Register attaches a replica's receive function.
func (n *Network) Register(id qpb.ReplicaID, h func(qpb.Message)) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.handlers[id] = h
}

// Unregister detaches a replica (messages to it are lost).
func (n *Network) Unregister(id qpb.ReplicaID) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.handlers, id)
}

// SetDropRate sets the probability that a message is lost.
func (n *Network) SetDropRate(p float64) { n.mu.Lock(); n.drop = p; n.mu.Unlock() }

// SetDelay sets the delivery delay range.
func (n *Network) SetDelay(min, max time.Duration) {
	n.mu.Lock()
	n.minDelay, n.maxDelay = min, max
	n.mu.Unlock()
}

// Block drops messages from one replica to another.
func (n *Network) Block(from, to qpb.ReplicaID) {
	n.mu.Lock()
	n.blocked[[2]qpb.ReplicaID{from, to}] = true
	n.mu.Unlock()
}

// Isolate blocks all traffic to and from id.
func (n *Network) Isolate(id qpb.ReplicaID, others []qpb.ReplicaID) {
	for _, o := range others {
		if o != id {
			n.Block(id, o)
			n.Block(o, id)
		}
	}
}

// Heal removes every partition.
func (n *Network) Heal() { n.mu.Lock(); clear(n.blocked); n.mu.Unlock() }

// Close stops all deliveries.
func (n *Network) Close() { n.mu.Lock(); n.closed = true; n.mu.Unlock() }

// Endpoint returns the transport of replica id.
func (n *Network) Endpoint(id qpb.ReplicaID) *Endpoint { return &Endpoint{net: n, id: id} }

// Endpoint implements node.Transport for one replica.
type Endpoint struct {
	net *Network
	id  qpb.ReplicaID
}

// Send implements node.Transport.
func (e *Endpoint) Send(msgs []qpb.Message) {
	n := e.net
	for i := range msgs {
		b := qpb.MarshalMessage(&msgs[i])
		to := msgs[i].To
		n.mu.Lock()
		if n.closed || n.blocked[[2]qpb.ReplicaID{e.id, to}] || (n.drop > 0 && n.rng.Float64() < n.drop) {
			n.mu.Unlock()
			continue
		}
		d := n.minDelay
		if n.maxDelay > n.minDelay {
			d += time.Duration(n.rng.Int64N(int64(n.maxDelay - n.minDelay)))
		}
		n.mu.Unlock()
		deliver := func() {
			n.mu.Lock()
			h := n.handlers[to]
			closed := n.closed
			n.mu.Unlock()
			if h == nil || closed {
				return
			}
			m, err := qpb.UnmarshalMessage(b)
			if err != nil {
				panic(err)
			}
			h(m)
		}
		if d <= 0 {
			deliver()
		} else {
			time.AfterFunc(d, deliver)
		}
	}
}
