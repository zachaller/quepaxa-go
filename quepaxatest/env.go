// Package quepaxatest provides a scriptable environment for data-driven
// interaction tests of QuePaxa replicas, in the style of etcd's rafttest.
//
// Tests are text files under testdata/. Each command drives the replicas
// step by step and prints what happened; the output is compared with the
// golden text in the file (regenerate with `go test ./quepaxatest -rewrite`).
//
// Commands:
//
//	add-nodes n=3 [alpha=8] [policy=static|round-robin|adaptive] [epoch=0] [ephemeral=true]
//	add-learner id=4 [via=1]          start an empty replica and propose AddLearner at `via`
//	propose id=1 data=x               submit an entry at a replica
//	propose-conf-change id=1 type=promote|remove|add-learner target=4
//	process-ready [id...]             handle each replica's Ready (persist, queue messages)
//	deliver-msgs [id...] [drop=1,2]   deliver queued messages to replicas (dropping from listed senders)
//	drop from=1 [to=2]                discard queued messages
//	stabilize [id...]                 process-ready and deliver-msgs until nothing is left
//	settle [id...] [n=1]              n times: tick, then stabilize, printing nothing
//	tick [id...] [n=1]                advance logical time
//	run [id...] [n=1]                 n times: tick, then stabilize (heartbeats are never printed)
//	crash id=1                        drop the replica's volatile state (storage keeps what was persisted)
//	restart id=1                      boot the replica from its storage
//	compact id=1                      snapshot the applied state
//	status id=1                       print status
//	log id=1                          print applied entries
//	safe-to-decommission id=1 target=3
//	conf id=1                         print the latest and effective configs, and whether settled
package quepaxatest

import (
	"bytes"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/cockroachdb/datadriven"
	quepaxa "github.com/zachaller/quepaxa-go"
	"github.com/zachaller/quepaxa-go/qpb"
)

// Env is the interaction environment.
type Env struct {
	t       *testing.T
	params  qpb.ClusterParams
	nodes   map[qpb.ReplicaID]*node
	inbox   map[qpb.ReplicaID][]qpb.Message
	out     *bytes.Buffer
	initial qpb.Config
	// ephemeral: replicas run with Config.Ephemeral.
	ephemeral bool
}

type node struct {
	id           qpb.ReplicaID
	rn           *quepaxa.RawNode
	store        *quepaxa.MemoryStorage
	applied      []quepaxa.CommittedEntry
	state        []string // applied data, rebuilt from snapshots
	appliedIndex uint64
	boots        uint64
}

// NewEnv returns an empty environment.
func NewEnv(t *testing.T) *Env {
	return &Env{t: t, nodes: map[qpb.ReplicaID]*node{}, inbox: map[qpb.ReplicaID][]qpb.Message{}}
}

// Handle runs one datadriven command.
func (e *Env) Handle(t *testing.T, d *datadriven.TestData) string {
	e.out = &bytes.Buffer{}
	var err error
	switch d.Cmd {
	case "add-nodes":
		err = e.addNodes(d)
	case "add-learner":
		err = e.addLearner(d)
	case "propose":
		err = e.propose(d)
	case "propose-conf-change":
		err = e.proposeConfChange(d)
	case "process-ready":
		for _, id := range e.ids(d) {
			e.processReady(id)
		}
	case "deliver-msgs":
		e.deliver(e.ids(d), dropSet(d))
	case "drop":
		e.drop(d)
	case "stabilize":
		e.stabilize(e.ids(d))
	case "run":
		// tick every replica once, then stabilize; n times
		for i := 0; i < intArg(d, "n", 1); i++ {
			for _, id := range e.ids(d) {
				if nd := e.nodes[id]; nd.rn != nil {
					nd.rn.Tick()
				}
			}
			e.stabilize(e.ids(d))
		}
	case "settle":
		out := e.out
		e.out = &bytes.Buffer{}
		for i := 0; i < intArg(d, "n", 1); i++ {
			for _, id := range e.ids(d) {
				if nd := e.nodes[id]; nd.rn != nil {
					nd.rn.Tick()
				}
			}
			e.stabilize(e.ids(d))
		}
		if strings.Contains(e.out.String(), "did not converge") {
			fmt.Fprintf(out, "stabilize did not converge")
		}
		e.out = out
	case "conf":
		id := qpb.ReplicaID(intArg(d, "id", 0))
		rn := e.nodes[id].rn
		s := rn.Status()
		fmt.Fprintf(e.out, "latest: %s max-id=%d\neffective: %s\nsettled=%v removed=%v", s.Config, s.Config.HighestID(), s.Effective, s.Settled, rn.Removed())
	case "tick":
		n := intArg(d, "n", 1)
		for i := 0; i < n; i++ {
			for _, id := range e.ids(d) {
				if nd := e.nodes[id]; nd.rn != nil {
					nd.rn.Tick()
				}
			}
		}
		fmt.Fprintf(e.out, "ok")
	case "crash":
		id := qpb.ReplicaID(intArg(d, "id", 0))
		e.nodes[id].rn = nil
		delete(e.inbox, id)
		fmt.Fprintf(e.out, "crashed %d", id)
	case "restart":
		id := qpb.ReplicaID(intArg(d, "id", 0))
		err = e.boot(e.nodes[id])
		if err == nil {
			fmt.Fprintf(e.out, "restarted %d incarnation=%d", id, e.nodes[id].rn.Incarnation())
		}
	case "compact":
		id := qpb.ReplicaID(intArg(d, "id", 0))
		nd := e.nodes[id]
		err = nd.rn.Compact([]byte(strings.Join(nd.state, ",")))
		if err == nil {
			fmt.Fprintf(e.out, "compacting %d at %d", id, nd.appliedIndex)
		}
	case "status":
		id := qpb.ReplicaID(intArg(d, "id", 0))
		s := e.nodes[id].rn.Status()
		fmt.Fprintf(e.out, "id=%d inc=%d commit=%d durable=%d applied=%d floor=%d fence=%d leader=%d config=%s",
			s.ID, s.Incarnation, s.Commit, s.DurableCommit, s.Applied, s.Floor, s.Fence, s.Leader, s.Config)
	case "log":
		id := qpb.ReplicaID(intArg(d, "id", 0))
		fmt.Fprintf(e.out, "%s", strings.Join(e.nodes[id].state, " "))
	case "safe-to-decommission":
		id := qpb.ReplicaID(intArg(d, "id", 0))
		ok, err2 := e.nodes[id].rn.SafeToDecommission(qpb.ReplicaID(intArg(d, "target", 0)))
		if err2 != nil {
			fmt.Fprintf(e.out, "error: %v", err2)
		} else {
			fmt.Fprintf(e.out, "%v", ok)
		}
	default:
		return fmt.Sprintf("unknown command %q", d.Cmd)
	}
	if err != nil {
		fmt.Fprintf(e.out, "error: %v", err)
	}
	if e.out.Len() == 0 {
		return "ok"
	}
	return e.out.String()
}

func (e *Env) addNodes(d *datadriven.TestData) error {
	n := intArg(d, "n", 3)
	e.params = qpb.ClusterParams{Alpha: uint64(intArg(d, "alpha", 8)), EpochLength: uint64(intArg(d, "epoch", 0))}
	e.ephemeral = strArg(d, "ephemeral", "false") == "true"
	switch strArg(d, "policy", "static") {
	case "round-robin":
		e.params.Policy = qpb.PolicyRoundRobin
	case "adaptive":
		e.params.Policy = qpb.PolicyAdaptive
	}
	var ids []qpb.ReplicaID
	for i := 1; i <= n; i++ {
		ids = append(ids, qpb.ReplicaID(i))
	}
	e.initial = quepaxa.NewBootstrapConfig(e.params, ids...)
	for _, id := range ids {
		nd := &node{id: id, store: quepaxa.NewMemoryStorage()}
		if err := nd.store.Bootstrap(e.initial); err != nil {
			return err
		}
		e.nodes[id] = nd
		if err := e.boot(nd); err != nil {
			return err
		}
	}
	fmt.Fprintf(e.out, "added %d nodes: %s", n, e.initial)
	return nil
}

func (e *Env) addLearner(d *datadriven.TestData) error {
	id := qpb.ReplicaID(intArg(d, "id", 0))
	via := qpb.ReplicaID(intArg(d, "via", 1))
	nd := &node{id: id, store: quepaxa.NewMemoryStorage()}
	e.nodes[id] = nd
	if err := e.boot(nd); err != nil {
		return err
	}
	_, err := e.nodes[via].rn.ProposeConfChange(qpb.ConfChange{Type: qpb.ConfAddLearner, ID: id})
	if err == nil {
		fmt.Fprintf(e.out, "started learner %d; proposed AddLearner at %d", id, via)
	}
	return err
}

func (e *Env) boot(nd *node) error {
	nd.boots++
	applied := uint64(0)
	nd.state = nil
	if snap, err := nd.store.Snapshot(); err == nil {
		applied = snap.Meta.Index
		if len(snap.Data) > 0 {
			nd.state = strings.Split(string(snap.Data), ",")
		}
	}
	nd.appliedIndex = applied
	rn, err := quepaxa.NewRawNode(quepaxa.Config{
		ID:           nd.id,
		Storage:      nd.store,
		Applied:      applied,
		Rand:         quepaxa.NewSeededRand(uint64(nd.id)*1000 + nd.boots),
		DisableTuner: true,
		Ephemeral:    e.ephemeral,
	})
	if err != nil {
		return err
	}
	nd.rn = rn
	return nil
}

func (e *Env) propose(d *datadriven.TestData) error {
	id := qpb.ReplicaID(intArg(d, "id", 0))
	bid, err := e.nodes[id].rn.Propose(qpb.Entry{Data: []byte(strArg(d, "data", ""))})
	if err == nil {
		fmt.Fprintf(e.out, "proposed %s", bid)
	}
	return err
}

func (e *Env) proposeConfChange(d *datadriven.TestData) error {
	id := qpb.ReplicaID(intArg(d, "id", 0))
	cc := qpb.ConfChange{ID: qpb.ReplicaID(intArg(d, "target", 0))}
	switch strArg(d, "type", "") {
	case "add-learner":
		cc.Type = qpb.ConfAddLearner
	case "promote":
		cc.Type = qpb.ConfPromote
	case "remove":
		cc.Type = qpb.ConfRemove
	default:
		return fmt.Errorf("unknown conf change type")
	}
	bid, err := e.nodes[id].rn.ProposeConfChange(cc)
	if err == nil {
		fmt.Fprintf(e.out, "proposed %s %s", cc.Type, bid)
	}
	return err
}

func (e *Env) processReady(id qpb.ReplicaID) bool {
	nd := e.nodes[id]
	if nd == nil || nd.rn == nil || !nd.rn.HasReady() {
		return false
	}
	rd := nd.rn.Ready()
	var lines []string
	for _, line := range strings.Split(strings.TrimRight(rd.String(), "\n"), "\n") {
		if line != "" && !strings.Contains(line, " Heartbeat ") {
			lines = append(lines, line)
		}
	}
	if len(lines) > 0 {
		fmt.Fprintf(e.out, "> %d handling Ready\n", id)
		for _, line := range lines {
			fmt.Fprintf(e.out, "  %s\n", line)
		}
	}
	nd.store.Apply(&rd)
	for _, m := range append(rd.Messages, rd.MessagesAfterSync...) {
		e.inbox[m.To] = append(e.inbox[m.To], m)
	}
	if rd.InstallSnapshot {
		nd.state = nil
		if len(rd.Snapshot.Data) > 0 {
			nd.state = strings.Split(string(rd.Snapshot.Data), ",")
		}
	}
	for _, c := range rd.Committed {
		if c.Entry.Type == qpb.EntryNormal {
			nd.state = append(nd.state, string(c.Entry.Data))
		}
	}
	nd.appliedIndex = rd.CommitIndex
	nd.applied = append(nd.applied, rd.Committed...)
	nd.rn.Advance()
	return true
}

func (e *Env) deliver(ids []qpb.ReplicaID, drop map[qpb.ReplicaID]bool) bool {
	any := false
	for _, id := range ids {
		msgs := e.inbox[id]
		delete(e.inbox, id)
		nd := e.nodes[id]
		for _, m := range msgs {
			any = true
			hb := m.Type == qpb.MsgHeartbeat
			if drop[m.From] || nd == nil || nd.rn == nil {
				if !hb {
					fmt.Fprintf(e.out, "dropped: %s\n", m.String())
				}
				continue
			}
			if !hb {
				fmt.Fprintf(e.out, "%s\n", m.String())
			}
			if err := nd.rn.Step(m); err != nil {
				fmt.Fprintf(e.out, "  error: %v\n", err)
			}
		}
	}
	return any
}

func (e *Env) drop(d *datadriven.TestData) {
	from := qpb.ReplicaID(intArg(d, "from", 0))
	to := qpb.ReplicaID(intArg(d, "to", 0))
	for id, msgs := range e.inbox {
		if to != 0 && id != to {
			continue
		}
		e.inbox[id] = slices.DeleteFunc(msgs, func(m qpb.Message) bool {
			if m.From == from {
				if m.Type != qpb.MsgHeartbeat {
					fmt.Fprintf(e.out, "dropped: %s\n", m.String())
				}
				return true
			}
			return false
		})
	}
}

func (e *Env) stabilize(ids []qpb.ReplicaID) {
	for i := 0; i < 1000; i++ {
		progress := false
		for _, id := range ids {
			if e.processReady(id) {
				progress = true
			}
		}
		if e.deliver(ids, nil) {
			progress = true
		}
		if !progress {
			return
		}
	}
	fmt.Fprintf(e.out, "stabilize did not converge\n")
}

func (e *Env) ids(d *datadriven.TestData) []qpb.ReplicaID {
	var out []qpb.ReplicaID
	for _, a := range d.CmdArgs {
		if len(a.Vals) == 0 {
			if v, err := strconv.Atoi(a.Key); err == nil {
				out = append(out, qpb.ReplicaID(v))
			}
		}
		if a.Key == "id" {
			for _, v := range a.Vals {
				n, _ := strconv.Atoi(v)
				out = append(out, qpb.ReplicaID(n))
			}
		}
	}
	if len(out) == 0 {
		for id := range e.nodes {
			out = append(out, id)
		}
		slices.Sort(out)
	}
	return out
}

func dropSet(d *datadriven.TestData) map[qpb.ReplicaID]bool {
	out := map[qpb.ReplicaID]bool{}
	for _, a := range d.CmdArgs {
		if a.Key == "drop" {
			for _, v := range a.Vals {
				n, _ := strconv.Atoi(v)
				out[qpb.ReplicaID(n)] = true
			}
		}
	}
	return out
}

func intArg(d *datadriven.TestData, key string, def int) int {
	for _, a := range d.CmdArgs {
		if a.Key == key && len(a.Vals) > 0 {
			n, err := strconv.Atoi(a.Vals[0])
			if err == nil {
				return n
			}
		}
	}
	return def
}

func strArg(d *datadriven.TestData, key, def string) string {
	for _, a := range d.CmdArgs {
		if a.Key == key && len(a.Vals) > 0 {
			return a.Vals[0]
		}
	}
	return def
}
