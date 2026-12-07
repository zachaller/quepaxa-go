package framework

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/anishathalye/porcupine"
	"github.com/zachaller/quepaxa-go/client"
)

// History records operations for linearizability checking.
type History struct {
	model porcupine.Model
	mu    sync.Mutex
	start time.Time
	ops   []porcupine.Operation
	stats TrafficStats
}

// TrafficStats summarises a traffic run.
type TrafficStats struct {
	OK, Unknown, Failed int
	ByOp                map[string]int
}

// NewHistory returns an empty history of KV server operations (KVModel).
func NewHistory() *History { return NewHistoryFor(KVModel) }

// NewHistoryFor returns an empty history checked against model.
func NewHistoryFor(model porcupine.Model) *History {
	return &History{model: model, start: time.Now(), stats: TrafficStats{ByOp: map[string]int{}}}
}

func (h *History) now() int64 { return time.Since(h.start).Nanoseconds() }

func (h *History) add(op porcupine.Operation, outcome string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	switch outcome {
	case "ok":
		h.stats.OK++
		h.ops = append(h.ops, op)
	case "unknown":
		h.stats.Unknown++
		h.ops = append(h.ops, op)
	default:
		h.stats.Failed++
	}
	h.stats.ByOp[op.Input.(Input).Op]++
}

// Operations returns a copy of the history.
func (h *History) Operations() []porcupine.Operation {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]porcupine.Operation(nil), h.ops...)
}

// Stats returns traffic statistics.
func (h *History) Stats() TrafficStats {
	h.mu.Lock()
	defer h.mu.Unlock()
	s := h.stats
	s.ByOp = map[string]int{}
	for k, v := range h.stats.ByOp {
		s.ByOp[k] = v
	}
	return s
}

// TrafficOptions configures RunTraffic.
type TrafficOptions struct {
	Workers int // default 8
	Keys    int // default 8
	// OpTimeout bounds one operation, retries included. Default 5s.
	OpTimeout time.Duration
	// Rate caps operations per second across workers (0: unlimited).
	Rate float64
	Seed uint64
	// SerializableReads reads local replica state without a read barrier.
	// Not linearizable: used by canary tests that the checker must fail.
	SerializableReads bool
}

// Driver runs operations against a system under test. The HTTP client
// (ClientDriver) and the embedded store (StoreDriver) both implement it.
type Driver interface {
	// Ops lists the Input.Op values the driver supports.
	Ops() []string
	// Do runs one operation. outcome is "ok", "unknown" (a write that may
	// have happened) or "failed" (a read that failed, or a write that
	// certainly did not happen).
	Do(ctx context.Context, in Input) (out Output, outcome string)
	Close()
}

// RunTraffic issues random puts, gets, deletes and compare-and-swaps
// through KV server clients until ctx is done, recording them in h.
func RunTraffic(ctx context.Context, newClient func() *client.Client, opts TrafficOptions, h *History) {
	RunDriverTraffic(ctx, func(int) Driver { return &ClientDriver{C: newClient(), Serializable: opts.SerializableReads} }, opts, h)
}

// RunDriverTraffic issues random operations through drivers (one per
// worker) until ctx is done, recording them in h. Values are unique per
// write, so the history pins down which write a read observed.
func RunDriverTraffic(ctx context.Context, newDriver func(worker int) Driver, opts TrafficOptions, h *History) {
	if opts.Workers == 0 {
		opts.Workers = 8
	}
	if opts.Keys == 0 {
		opts.Keys = 8
	}
	if opts.OpTimeout == 0 {
		opts.OpTimeout = 5 * time.Second
	}
	var wg sync.WaitGroup
	for w := range opts.Workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			d := newDriver(w)
			defer d.Close()
			ops := map[string]bool{}
			for _, op := range d.Ops() {
				ops[op] = true
			}
			rng := rand.New(rand.NewPCG(opts.Seed, uint64(w)))
			var interval time.Duration
			if opts.Rate > 0 {
				interval = time.Duration(float64(time.Second) * float64(opts.Workers) / opts.Rate)
			}
			lastVal := map[string]string{}
			lastVer := map[string]uint64{}
			var epoch uint64
			for n := 0; ctx.Err() == nil; n++ {
				key := fmt.Sprintf("k%d", rng.IntN(opts.Keys))
				in := Input{Key: key}
				val := fmt.Sprintf("w%d-%d", w, n)
				switch r := rng.IntN(20); {
				case r < 7:
					in.Op = "get"
				case r < 12:
					in.Op, in.Value = "put", val
				case r < 14:
					in.Op = "delete"
				case r < 16 || !ops["casv"]:
					in.Value = val
					if v, ok := lastVal[key]; ok && rng.IntN(4) != 0 && ops["cas"] {
						in.Op, in.Expected, in.ExpectPresent = "cas", v, true
					} else if ops["create"] {
						in.Op = "create"
					} else {
						in.Op = "cas" // expecting the key to be absent
					}
				default:
					in.Op, in.Value, in.ExpectVersion = "casv", val, lastVer[key]
					if rng.IntN(5) == 0 {
						in.ExpectVersion += uint64(rng.IntN(3))
					}
				}
				octx, cancel := context.WithTimeout(context.Background(), opts.OpTimeout)
				call := h.now()
				out, outcome := d.Do(octx, in)
				cancel()
				if ed, ok := d.(interface{ LastEpoch() uint64 }); ok {
					if e := ed.LastEpoch(); e != in.Epoch {
						in.Epoch = e
						if e != epoch {
							// A new epoch starts empty: forget what was seen.
							clear(lastVal)
							clear(lastVer)
							epoch = e
						}
					}
				}
				ret := h.now()
				if outcome == "unknown" {
					ret = math.MaxInt64
				}
				if outcome == "ok" {
					cond := in.Op == "cas" || in.Op == "casv" || in.Op == "create"
					if out.Found && out.Value != "" {
						lastVal[key] = out.Value
					}
					if in.Op == "get" || cond && !out.Succeeded {
						lastVer[key] = out.Version
					}
					if in.Op == "put" || cond && out.Succeeded {
						lastVal[key], lastVer[key] = in.Value, out.Version
					}
				}
				h.add(porcupine.Operation{ClientId: w, Input: in, Call: call, Output: out, Return: ret}, outcome)
				if interval > 0 {
					select {
					case <-ctx.Done():
					case <-time.After(interval):
					}
				}
			}
		}()
	}
	wg.Wait()
}

// ClientDriver runs operations through a KV server client.
type ClientDriver struct {
	C *client.Client
	// Serializable reads local replica state without a read barrier.
	Serializable bool
}

// Ops implements Driver.
func (d *ClientDriver) Ops() []string { return []string{"get", "put", "delete", "cas"} }

// Close implements Driver.
func (d *ClientDriver) Close() { d.C.Close() }

// Do implements Driver.
func (d *ClientDriver) Do(ctx context.Context, in Input) (Output, string) {
	return do(ctx, d.C, in, d.Serializable)
}

// do runs one operation. outcome is "ok", "unknown" (a write that may have
// happened) or "failed" (a read that failed, or a write that certainly did
// not happen).
func do(ctx context.Context, c *client.Client, in Input, serializable bool) (Output, string) {
	var r client.Response
	var err error
	if in.Op == "get" && serializable {
		if r, err = c.GetSerializable(ctx, in.Key); err != nil {
			return Output{}, "failed"
		}
		return Output{Found: r.Found, Value: string(r.Value)}, "ok"
	}
	switch in.Op {
	case "get":
		r, err = c.Get(ctx, in.Key)
	case "put":
		r, err = c.Put(ctx, in.Key, []byte(in.Value))
	case "delete":
		r, err = c.Delete(ctx, in.Key)
	case "cas":
		r, err = c.CompareAndSwap(ctx, in.Key, []byte(in.Expected), in.ExpectPresent, []byte(in.Value))
	}
	if err != nil {
		if in.Op == "get" {
			return Output{}, "failed"
		}
		var ae *client.APIError
		if errors.As(err, &ae) && ae.Code == "bad_request" {
			return Output{}, "failed"
		}
		return Output{Unknown: true}, "unknown"
	}
	return Output{Found: r.Found, Value: string(r.Value), Succeeded: r.Succeeded}, "ok"
}
