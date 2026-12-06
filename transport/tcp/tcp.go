// Package tcp is a TCP transport for QuePaxa replicas.
//
// Each replica listens on one address and keeps one outbound connection per
// peer, written by a dedicated goroutine from a bounded queue (messages are
// dropped when the queue is full; the protocol retransmits). A connection
// starts with a handshake naming the cluster, the sender and the intended
// recipient, so that misdirected or cross-cluster traffic is refused.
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
	magic        = 0x51505831 // "QPX1"
	maxFrameSize = 256 << 20
)

// Config configures a Transport.
type Config struct {
	ID        qpb.ReplicaID
	ClusterID uint64
	// Listen is the address to accept peer connections on.
	Listen string
	// Listener, if set, is used instead of listening on Listen.
	Listener net.Listener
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
	peers map[qpb.ReplicaID]*peer
	conns map[net.Conn]struct{}
	done  chan struct{}
	wg    sync.WaitGroup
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
	t := &Transport{cfg: cfg, ln: ln, addrs: map[qpb.ReplicaID]string{}, peers: map[qpb.ReplicaID]*peer{}, conns: map[net.Conn]struct{}{}, done: make(chan struct{})}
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
		if a, ok := addrs[id]; !ok || a != p.addr {
			p.close()
			delete(t.peers, id)
		}
	}
	t.addrs = map[qpb.ReplicaID]string{}
	for id, a := range addrs {
		if id != t.cfg.ID {
			t.addrs[id] = a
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
		return nil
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

type hello struct {
	ClusterID uint64
	From, To  qpb.ReplicaID
}

func writeHello(w io.Writer, h hello) error {
	var b [28]byte
	binary.BigEndian.PutUint32(b[0:], magic)
	binary.BigEndian.PutUint64(b[4:], h.ClusterID)
	binary.BigEndian.PutUint64(b[12:], uint64(h.From))
	binary.BigEndian.PutUint64(b[20:], uint64(h.To))
	_, err := w.Write(b[:])
	return err
}

func readHello(r io.Reader) (hello, error) {
	var b [28]byte
	if _, err := io.ReadFull(r, b[:]); err != nil {
		return hello{}, err
	}
	if binary.BigEndian.Uint32(b[0:]) != magic {
		return hello{}, errors.New("tcp: bad magic")
	}
	return hello{ClusterID: binary.BigEndian.Uint64(b[4:]), From: qpb.ReplicaID(binary.BigEndian.Uint64(b[12:])), To: qpb.ReplicaID(binary.BigEndian.Uint64(b[20:]))}, nil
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
	_ = c.SetReadDeadline(time.Time{})
	var lb [4]byte
	buf := make([]byte, 0, 4096)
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
	if err := writeHello(c, hello{ClusterID: p.t.cfg.ClusterID, From: p.t.cfg.ID, To: p.id}); err != nil {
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
