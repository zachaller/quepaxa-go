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

// NewHistory returns an empty history.
func NewHistory() *History {
	return &History{start: time.Now(), stats: TrafficStats{ByOp: map[string]int{}}}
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

// RunTraffic issues random puts, gets, deletes and compare-and-swaps until
// ctx is done, recording them in h. Values are unique per write, so the
// history pins down which write a read observed.
func RunTraffic(ctx context.Context, newClient func() *client.Client, opts TrafficOptions, h *History) {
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
			c := newClient()
			defer c.Close()
			rng := rand.New(rand.NewPCG(opts.Seed, uint64(w)))
			var interval time.Duration
			if opts.Rate > 0 {
				interval = time.Duration(float64(time.Second) * float64(opts.Workers) / opts.Rate)
			}
			lastVal := map[string]string{}
			for n := 0; ctx.Err() == nil; n++ {
				key := fmt.Sprintf("k%d", rng.IntN(opts.Keys))
				in := Input{Key: key}
				switch r := rng.IntN(10); {
				case r < 4:
					in.Op = "get"
				case r < 7:
					in.Op, in.Value = "put", fmt.Sprintf("w%d-%d", w, n)
				case r < 8:
					in.Op = "delete"
				default:
					in.Op, in.Value = "cas", fmt.Sprintf("w%d-%d", w, n)
					if v, ok := lastVal[key]; ok && rng.IntN(4) != 0 {
						in.Expected, in.ExpectPresent = v, true
					}
				}
				octx, cancel := context.WithTimeout(context.Background(), opts.OpTimeout)
				call := h.now()
				out, outcome := do(octx, c, in, opts.SerializableReads)
				cancel()
				ret := h.now()
				if outcome == "unknown" {
					ret = math.MaxInt64
				}
				if outcome == "ok" && out.Found {
					lastVal[key] = out.Value
				}
				if outcome == "ok" && (in.Op == "put" || (in.Op == "cas" && out.Succeeded)) {
					lastVal[key] = in.Value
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
