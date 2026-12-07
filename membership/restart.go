package membership

import (
	"context"
	"fmt"

	"github.com/zachaller/quepaxa-go/qpb"
)

// The automatic restart rule.
//
// A registered member is certainly dead when it has a death certificate,
// established by an uncached pod read made after the record was read:
//   - its pod does not exist, or exists with another UID (a new pod reused
//     the name);
//   - its pod is in a terminal phase;
//   - the record holds a higher-ID registration for the same pod (its
//     container restarted: the old process is gone, since a pod runs one
//     container instance at a time).
//
// A process may start a new generation only if every candidate real voter
// set (see Record.VoterSets) has fewer members without a certificate than
// a quorum: then no quorum of the real configuration can still be alive,
// so nothing acknowledged can be served by the old generation any more.
//
// This relies on pods not being force-deleted while their node is
// partitioned away (the assumption StatefulSets also make): a deleted pod
// object must mean its processes are gone. A pod on a node that died hard
// gets no certificate until its object is removed, so a restart waits for
// that.

// Certificates reports which registrations of rec have a death
// certificate. rec must have been read before this call.
func Certificates(ctx context.Context, p Platform, rec *Record) (map[qpb.ReplicaID]bool, error) {
	dead := map[qpb.ReplicaID]bool{}
	newest := map[string]qpb.ReplicaID{} // pod name/UID → highest registered ID
	all := rec.All()
	for _, g := range all {
		k := g.PodName + "/" + g.PodUID
		if g.ID > newest[k] {
			newest[k] = g.ID
		}
	}
	pods := map[string]Pod{}
	for _, g := range all {
		if newest[g.PodName+"/"+g.PodUID] > g.ID {
			dead[g.ID] = true
			continue
		}
		pod, ok := pods[g.PodName]
		if !ok {
			var err error
			if pod, err = p.Pod(ctx, g.PodName); err != nil {
				return nil, fmt.Errorf("membership: reading pod %s: %w", g.PodName, err)
			}
			pods[g.PodName] = pod
		}
		if !pod.Exists || pod.UID != g.PodUID || pod.Terminal {
			dead[g.ID] = true
		}
	}
	return dead, nil
}

func quorum(n int) int { return n/2 + 1 }

// MayRestart reports whether, given the certificates, no candidate real
// voter set can still have a live quorum.
func MayRestart(rec *Record, dead map[qpb.ReplicaID]bool) bool {
	for _, set := range rec.VoterSets() {
		live := 0
		for _, g := range set {
			if !dead[g.ID] {
				live++
			}
		}
		if live >= quorum(len(set)) {
			return false
		}
	}
	return true
}
