package framework

import (
	"context"
	"math/rand/v2"
	"strconv"
	"sync"

	"github.com/zachaller/quepaxa-go/membership"
)

// FakePlatform is an in-memory membership.Platform: a record with
// compare-and-swap, and pod objects. With StaleReads > 0, LoadRecord
// sometimes returns an older version of the record, as a lagging cache
// would; StoreRecord still refuses stale versions.
type FakePlatform struct {
	mu         sync.Mutex
	rng        *rand.Rand
	rec        []byte
	ver        int
	history    []fakeVersion // recent versions, for stale reads
	pods       map[string]membership.Pod
	staleReads float64
	writes     int
}

type fakeVersion struct {
	rec []byte
	ver int
}

// NewFakePlatform returns an empty platform.
func NewFakePlatform(seed uint64) *FakePlatform {
	return &FakePlatform{rng: rand.New(rand.NewPCG(seed, 5)), pods: map[string]membership.Pod{}}
}

// SetStaleReads sets the probability that LoadRecord returns an older
// version.
func (p *FakePlatform) SetStaleReads(prob float64) {
	p.mu.Lock()
	p.staleReads = prob
	p.mu.Unlock()
}

// LoadRecord implements membership.Platform.
func (p *FakePlatform) LoadRecord(ctx context.Context) ([]byte, string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.history) > 1 && p.rng.Float64() < p.staleReads {
		v := p.history[p.rng.IntN(len(p.history)-1)]
		if v.rec == nil {
			return nil, "", membership.ErrNoRecord
		}
		return append([]byte(nil), v.rec...), strconv.Itoa(v.ver), nil
	}
	if p.rec == nil {
		return nil, "", membership.ErrNoRecord
	}
	return append([]byte(nil), p.rec...), strconv.Itoa(p.ver), nil
}

// StoreRecord implements membership.Platform.
func (p *FakePlatform) StoreRecord(ctx context.Context, rec []byte, version string) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if version == "" {
		if p.rec != nil {
			return "", membership.ErrConflict
		}
	} else if p.rec == nil || version != strconv.Itoa(p.ver) {
		return "", membership.ErrConflict
	}
	p.set(append([]byte(nil), rec...))
	return strconv.Itoa(p.ver), nil
}

func (p *FakePlatform) set(rec []byte) {
	p.ver++
	p.writes++
	p.rec = rec
	p.history = append(p.history, fakeVersion{rec: rec, ver: p.ver})
	if len(p.history) > 8 {
		p.history = p.history[1:]
	}
}

// DeleteRecord removes the record.
func (p *FakePlatform) DeleteRecord() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.set(nil)
}

// Record returns the current record (ok false if none).
func (p *FakePlatform) Record() (membership.Record, bool) {
	p.mu.Lock()
	b := p.rec
	p.mu.Unlock()
	if b == nil {
		return membership.Record{}, false
	}
	r, err := membership.DecodeRecord(b)
	return r, err == nil
}

// Pod implements membership.Platform (always current).
func (p *FakePlatform) Pod(ctx context.Context, name string) (membership.Pod, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.pods[name], nil
}

// SetPod creates or replaces a pod object.
func (p *FakePlatform) SetPod(name string, pod membership.Pod) {
	p.mu.Lock()
	defer p.mu.Unlock()
	pod.Exists = true
	p.pods[name] = pod
}

// DeletePod removes a pod object.
func (p *FakePlatform) DeletePod(name string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.pods, name)
}
