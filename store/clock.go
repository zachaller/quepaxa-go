package store

import (
	"context"
	"time"
)

// The time proposer. Every replica runs one. A replica of rank r proposes
// Advance{seq, elapsed} once elapsed >= interval*(r+1), where elapsed is
// local time since it applied the entry that set seq. Rank 0 normally wins;
// if it is down or slow, rank 1 proposes one interval later, and so on, so
// time keeps moving while any replica can reach a quorum. Advances for an
// old sequence are rejected when applied, so duplicates are harmless.

// clockDue reports whether a proposer of the given rank should propose now,
// and the Delta to propose.
func clockDue(seqAt, now time.Duration, rank int, interval time.Duration) (bool, uint64) {
	elapsed := now - seqAt
	if elapsed < 0 {
		return false, 0
	}
	if elapsed < interval*time.Duration(rank+1) {
		return false, 0
	}
	return true, uint64(elapsed / time.Millisecond)
}

// runClock proposes Advances until ctx ends. rank reports this replica's
// current rank; propose submits an encoded entry and waits for it.
func (s *Store) runClock(ctx context.Context, rank func() int, propose func(context.Context, []byte) error) {
	t := time.NewTicker(s.opts.TickInterval / 4)
	defer t.Stop()
	var lastSeq uint64
	var tried bool
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		seq, at, work := s.sm.clockState()
		if !work {
			continue
		}
		if seq != lastSeq {
			lastSeq, tried = seq, false
		}
		due, delta := clockDue(at, s.sm.clock(), rank(), s.opts.TickInterval)
		if !due || tried && s.sm.clock()-at < 4*s.opts.TickInterval*time.Duration(rank()+1) {
			continue // proposed for this sequence already; retry only if it stalls
		}
		tried = true
		o := op{kind: opAdvance, seq: seq, delta: delta}
		pctx, cancel := context.WithTimeout(ctx, 4*s.opts.TickInterval)
		_ = propose(pctx, o.encode())
		cancel()
	}
}
