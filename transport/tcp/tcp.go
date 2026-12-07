// Package tcp is a TCP transport for QuePaxa replicas.
//
// Each replica listens on one address and keeps one outbound connection per
// peer, written by a dedicated goroutine from a bounded queue (messages are
// dropped when the queue is full; the protocol retransmits). A connection
// starts with a handshake naming the cluster, the sender, the intended
// recipient and the sender's advertised address, so that misdirected or
// cross-cluster traffic is refused. A peer that connects with an ID the
// address book does not list (for example a member removed while it was
// partitioned) is answered at the address it advertised.
// Frames are a 4-byte big-endian length followed by an encoded qpb.Message.
// Use TLS (Config.TLS) in production: the protocol's randomised liveness
// assumes the network adversary cannot read message contents.
package tcp

import (
	"bufio"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/zachaller/quepaxa-go/qpb"
)

const (
	magic        = 0x51505832 // "QPX2"
	maxFrameSize = 256 << 20
	maxAddrLen   = 1024
	// learnedTTL: how long an address learned from a handshake is kept
	// after the last connection from that peer.
	learnedTTL = time.Minute
)

// Config configures a Transport.
type Config struct {
	ID        qpb.ReplicaID
	ClusterID uint64
	// Listen is the address to accept peer connections on.
	Listen string
	// Listener, if set, is used instead of listening on Listen.
	Listener net.Listener
	// Advertise is the address announced in the handshake (default: the
	// listening address).
	Advertise string
	// TLS, if set, is used for both accepted and dialled connections.
	TLS *tls.Config
	// Handler receives every inbound message. It must not block.
	Handler      func(qpb.Message)
	QueueSize    int           // per peer, default 4096
	DialTimeout  time.Duration // default 1s
	WriteTimeout time.Duration // default 5s
	Logger       *slog.Logger
}

// Transport implements node.Transport over TCP.
type Transport struct {
	cfg   Config
	ln    net.Listener
	mu    sync.Mutex
	addrs map[qpb.ReplicaID]string
	// learned: addresses from handshakes of peers the address book does
	// not list, with when they were last seen.
	learned map[qpb.ReplicaID]learnedAddr
	peers   map[qpb.ReplicaID]*peer
	conns   map[net.Conn]struct{}
	done    chan struct{}
	wg      sync.WaitGroup
}

// New starts listening.
func New(cfg Config) (*Transport, error) {
	if cfg.Handler == nil || cfg.ID == qpb.None {
		return nil, errors.New("tcp: ID and Handler are required")
	}
	if cfg.QueueSize <= 0 {
		cfg.QueueSize = 4096
	}
	if cfg.DialTimeout <= 0 {
		cfg.DialTimeout = time.Second
	}
	if cfg.WriteTimeout <= 0 {
		cfg.WriteTimeout = 5 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	ln := cfg.Listener
	if ln == nil {
		var err error
		ln, err = net.Listen("tcp", cfg.Listen)
		if err != nil {
			return nil, err
		}
	}
	if cfg.TLS != nil {
		ln = tls.NewListener(ln, cfg.TLS)
	}
	if cfg.Advertise == "" {
		cfg.Advertise = ln.Addr().String()
	}
	t := &Transport{cfg: cfg, ln: ln, addrs: map[qpb.ReplicaID]string{}, learned: map[qpb.ReplicaID]learnedAddr{}, peers: map[qpb.ReplicaID]*peer{}, conns: map[net.Conn]struct{}{}, done: make(chan struct{})}
	t.wg.Add(1)
	go t.accept()
	return t, nil
}

// Addr returns the listening address.
func (t *Transport) Addr() net.Addr { return t.ln.Addr() }

// SetPeers replaces the address book. Peers no longer listed are closed.
func (t *Transport) SetPeers(addrs map[qpb.ReplicaID]string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for id, p := range t.peers {
		a, ok := addrs[id]
		if !ok {
			if l, learned := t.learned[id]; learned {
				a, ok = l.addr, true
			}
		}
		if !ok || a != p.addr {
			p.close()
			delete(t.peers, id)
		}
	}
	t.addrs = map[qpb.ReplicaID]string{}
	for id, a := range addrs {
		if id != t.cfg.ID {
			t.addrs[id] = a
			delete(t.learned, id)
		}
	}
}

// Send implements node.Transport.
func (t *Transport) Send(msgs []qpb.Message) {
	for i := range msgs {
		p := t.peer(msgs[i].To)
		if p == nil {
			continue
		}
		b := qpb.MarshalMessage(&msgs[i])
		select {
		case p.q <- b:
		default: // queue full: drop
		}
	}
}

func (t *Transport) peer(id qpb.ReplicaID) *peer {
	t.mu.Lock()
	defer t.mu.Unlock()
	select {
	case <-t.done:
		return nil
	default:
	}
	if p := t.peers[id]; p != nil {
		return p
	}
	addr, ok := t.addrs[id]
	if !ok {
		l, learned := t.learned[id]
		if !learned {
			return nil
		}
		addr = l.addr
	}
	p := &peer{t: t, id: id, addr: addr, q: make(chan []byte, t.cfg.QueueSize), stop: make(chan struct{})}
	t.peers[id] = p
	t.wg.Add(1)
	go p.run()
	return p
}

// Close stops the transport and waits for its goroutines.
func (t *Transport) Close() error {
	t.mu.Lock()
	select {
	case <-t.done:
		t.mu.Unlock()
		return nil
	default:
	}
	close(t.done)
	for _, p := range t.peers {
		p.close()
	}
	for c := range t.conns {
		_ = c.Close()
	}
	t.mu.Unlock()
	err := t.ln.Close()
	t.wg.Wait()
	return err
}

type learnedAddr struct {
	addr string
	seen time.Time
}

type hello struct {
	ClusterID uint64
	From, To  qpb.ReplicaID
	Addr      string // the sender's advertised address
}

func writeHello(w io.Writer, h hello) error {
	if len(h.Addr) > maxAddrLen {
		return errors.New("tcp: advertised address too long")
	}
	b := make([]byte, 30, 30+len(h.Addr))
	binary.BigEndian.PutUint32(b[0:], magic)
	binary.BigEndian.PutUint64(b[4:], h.ClusterID)
	binary.BigEndian.PutUint64(b[12:], uint64(h.From))
	binary.BigEndian.PutUint64(b[20:], uint64(h.To))
	binary.BigEndian.PutUint16(b[28:], uint16(len(h.Addr)))
	b = append(b, h.Addr...)
	_, err := w.Write(b)
	return err
}

func readHello(r io.Reader) (hello, error) {
	var b [30]byte
	if _, err := io.ReadFull(r, b[:]); err != nil {
		return hello{}, err
	}
	if binary.BigEndian.Uint32(b[0:]) != magic {
		return hello{}, errors.New("tcp: bad magic")
	}
	h := hello{ClusterID: binary.BigEndian.Uint64(b[4:]), From: qpb.ReplicaID(binary.BigEndian.Uint64(b[12:])), To: qpb.ReplicaID(binary.BigEndian.Uint64(b[20:]))}
	n := binary.BigEndian.Uint16(b[28:])
	if n > maxAddrLen {
		return hello{}, errors.New("tcp: advertised address too long")
	}
	a := make([]byte, n)
	if _, err := io.ReadFull(r, a); err != nil {
		return hello{}, err
	}
	h.Addr = string(a)
	return h, nil
}

// learn records the address a peer the address book does not list
// advertised, so that it can be answered.
func (t *Transport) learn(h hello) {
	if h.Addr == "" || h.From == t.cfg.ID || h.From == qpb.None {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, listed := t.addrs[h.From]; listed {
		return
	}
	now := time.Now()
	for id, l := range t.learned {
		if now.Sub(l.seen) > learnedTTL {
			delete(t.learned, id)
			if p := t.peers[id]; p != nil {
				if _, listed := t.addrs[id]; !listed {
					p.close()
					delete(t.peers, id)
				}
			}
		}
	}
	if old, ok := t.learned[h.From]; ok && old.addr != h.Addr {
		if p := t.peers[h.From]; p != nil {
			p.close()
			delete(t.peers, h.From)
		}
	}
	t.learned[h.From] = learnedAddr{addr: h.Addr, seen: now}
}

func (t *Transport) accept() {
	defer t.wg.Done()
	for {
		c, err := t.ln.Accept()
		if err != nil {
			select {
			case <-t.done:
				return
			default:
			}
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				continue
			}
			t.cfg.Logger.Warn("accept", "err", err)
			time.Sleep(10 * time.Millisecond)
			continue
		}
		t.mu.Lock()
		select {
		case <-t.done:
			t.mu.Unlock()
			_ = c.Close()
			return
		default:
		}
		t.conns[c] = struct{}{}
		t.mu.Unlock()
		t.wg.Add(1)
		go t.serve(c)
	}
}

func (t *Transport) serve(c net.Conn) {
	defer t.wg.Done()
	defer func() {
		_ = c.Close()
		t.mu.Lock()
		delete(t.conns, c)
		t.mu.Unlock()
	}()
	_ = c.SetReadDeadline(time.Now().Add(10 * time.Second))
	r := bufio.NewReaderSize(c, 64<<10)
	h, err := readHello(r)
	if err != nil {
		return
	}
	if h.ClusterID != t.cfg.ClusterID || h.To != t.cfg.ID {
		t.cfg.Logger.Warn("refusing connection", "cluster", h.ClusterID, "to", uint64(h.To), "from", uint64(h.From))
		return
	}
	t.learn(h)
	_ = c.SetReadDeadline(time.Time{})
	var lb [4]byte
	buf := make([]byte, 0, 4096)
	lastLearn := time.Now()
	for {
		if _, err := io.ReadFull(r, lb[:]); err != nil {
			return
		}
		n := binary.BigEndian.Uint32(lb[:])
		if n > maxFrameSize {
			t.cfg.Logger.Warn("frame too large", "from", uint64(h.From), "size", n)
			return
		}
		if cap(buf) < int(n) {
			buf = make([]byte, n)
		}
		buf = buf[:n]
		if _, err := io.ReadFull(r, buf); err != nil {
			return
		}
		m, err := qpb.UnmarshalMessage(buf)
		if err != nil {
			t.cfg.Logger.Warn("bad message", "from", uint64(h.From), "err", err)
			return
		}
		if m.From != h.From || m.To != t.cfg.ID {
			t.cfg.Logger.Warn("message does not match handshake", "from", uint64(m.From), "conn", uint64(h.From))
			return
		}
		t.cfg.Handler(m)
		if now := time.Now(); now.Sub(lastLearn) > learnedTTL/6 {
			lastLearn = now
			t.learn(h) // keep a learned address alive while the peer talks
		}
	}
}

type peer struct {
	t    *Transport
	id   qpb.ReplicaID
	addr string
	q    chan []byte
	stop chan struct{}
	once sync.Once
}

func (p *peer) close() { p.once.Do(func() { close(p.stop) }) }

func (p *peer) run() {
	defer p.t.wg.Done()
	backoff := 10 * time.Millisecond
	for {
		select {
		case <-p.stop:
			return
		default:
		}
		c, err := p.dial()
		if err != nil {
			select {
			case <-p.stop:
				return
			case <-time.After(backoff):
			}
			backoff = min(2*backoff, time.Second)
			// Drop what queued up while the peer was unreachable.
			p.drain()
			continue
		}
		backoff = 10 * time.Millisecond
		err = p.write(c)
		_ = c.Close()
		if err != nil {
			p.t.cfg.Logger.Debug("peer connection lost", "peer", uint64(p.id), "err", err)
		}
	}
}

func (p *peer) drain() {
	for {
		select {
		case <-p.q:
		default:
			return
		}
	}
}

func (p *peer) dial() (net.Conn, error) {
	d := net.Dialer{Timeout: p.t.cfg.DialTimeout}
	var c net.Conn
	var err error
	if p.t.cfg.TLS != nil {
		c, err = tls.DialWithDialer(&d, "tcp", p.addr, p.t.cfg.TLS)
	} else {
		c, err = d.Dial("tcp", p.addr)
	}
	if err != nil {
		return nil, err
	}
	_ = c.SetWriteDeadline(time.Now().Add(p.t.cfg.WriteTimeout))
	if err := writeHello(c, hello{ClusterID: p.t.cfg.ClusterID, From: p.t.cfg.ID, To: p.id, Addr: p.t.cfg.Advertise}); err != nil {
		_ = c.Close()
		return nil, err
	}
	return c, nil
}

func (p *peer) write(c net.Conn) error {
	w := bufio.NewWriterSize(c, 64<<10)
	var lb [4]byte
	for {
		var b []byte
		select {
		case <-p.stop:
			return nil
		case b = <-p.q:
		}
		for {
			binary.BigEndian.PutUint32(lb[:], uint32(len(b)))
			_ = c.SetWriteDeadline(time.Now().Add(p.t.cfg.WriteTimeout))
			if _, err := w.Write(lb[:]); err != nil {
				return err
			}
			if _, err := w.Write(b); err != nil {
				return err
			}
			select {
			case b = <-p.q:
				continue
			default:
			}
			break
		}
		if err := w.Flush(); err != nil {
			return fmt.Errorf("flush: %w", err)
		}
	}
}
