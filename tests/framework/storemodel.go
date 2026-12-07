package framework

import (
	"fmt"

	"github.com/anishathalye/porcupine"
)

// The store's sequential specification, for histories recorded by store
// traffic (StoreDriver). Operations, by Input.Op:
//
//	get     -> Found, Value, Version
//	put     -> Found (the key existed), Version (the new version)
//	delete  -> Found
//	cas     put Value if the current value is Expected
//	casv    put Value if the current version is ExpectVersion
//	create  put Value if the key is absent
//
// A conditional write reports Succeeded, and the version it saw when it
// failed (0 if absent). Versions are store revisions, so the model knows
// only that each write's version exceeds every earlier one; after a write
// whose outcome is unknown, the key's version is unknown until an
// operation reports it. A casv on an unknown version with an unknown
// outcome may or may not have applied: the model is nondeterministic.
//
// Operations are partitioned by epoch as well as by key: a new generation
// starts empty, so each epoch is checked on its own.

type storeState struct {
	present bool
	value   string
	known   bool   // ver is the exact version (when present)
	ver     uint64 // exact version, or a lower bound when !known
	floor   uint64 // every later write has a version >= floor
}

// learn checks a reported version v against s and records it.
func (s storeState) learn(v uint64) (storeState, bool) {
	if !s.present {
		return s, v == 0
	}
	if s.known {
		return s, v == s.ver
	}
	if v < s.ver {
		return s, false
	}
	s.known, s.ver = true, v
	if s.floor <= v {
		s.floor = v + 1
	}
	return s, true
}

// wrote is s after a write of value; v is its version (0: unknown).
func (s storeState) wrote(value string, v uint64) (storeState, bool) {
	if v != 0 && v < s.floor {
		return s, false
	}
	n := storeState{present: true, value: value, floor: s.floor + 1}
	if v != 0 {
		n.known, n.ver, n.floor = true, v, v+1
	} else {
		n.ver = s.floor
	}
	return n, true
}

func storeStep(state, input, output any) []any {
	s := state.(storeState)
	in := input.(Input)
	out := output.(Output)
	one := func(n storeState, ok bool) []any {
		if !ok {
			return nil
		}
		return []any{n}
	}
	if out.Unknown {
		switch in.Op {
		case "put":
			n, _ := s.wrote(in.Value, 0)
			return []any{n}
		case "delete":
			return []any{storeState{floor: s.floor}}
		}
		// A conditional write: applied if its condition held, else not.
		var holds, maybe bool
		switch in.Op {
		case "cas":
			holds = s.present && s.value == in.Expected
		case "create":
			holds = !s.present
		case "casv":
			holds = s.present && s.known && s.ver == in.ExpectVersion
			maybe = s.present && !s.known && in.ExpectVersion >= s.ver
		}
		n, _ := s.wrote(in.Value, 0)
		switch {
		case holds:
			return []any{n}
		case maybe:
			return []any{n, s}
		}
		return []any{s}
	}
	if out.Found != s.present {
		return nil
	}
	switch in.Op {
	case "get":
		if s.present && out.Value != s.value {
			return nil
		}
		return one(s.learn(out.Version))
	case "put":
		return one(s.wrote(in.Value, out.Version))
	case "delete":
		return []any{storeState{floor: s.floor}}
	case "cas", "create", "casv":
		var holds bool
		switch in.Op {
		case "cas":
			holds = s.present && s.value == in.Expected
		case "create":
			holds = !s.present
		case "casv":
			if out.Succeeded {
				// The version was ExpectVersion.
				var ok bool
				if s, ok = s.learn(in.ExpectVersion); !ok {
					return nil
				}
			} else if s.present {
				n, ok := s.learn(out.Version)
				if !ok || n.ver == in.ExpectVersion {
					return nil
				}
				s = n
			}
			holds = out.Succeeded
		}
		if out.Succeeded != holds {
			return nil
		}
		if holds {
			return one(s.wrote(in.Value, out.Version))
		}
		return one(s.learn(out.Version))
	}
	return nil
}

// StoreModel is the store's specification, partitioned by key.
var StoreModel = (&porcupine.NondeterministicModel{
	Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
		type pk struct {
			epoch uint64
			key   string
		}
		by := map[pk][]porcupine.Operation{}
		var keys []pk
		for _, op := range history {
			in := op.Input.(Input)
			k := pk{in.Epoch, in.Key}
			if _, ok := by[k]; !ok {
				keys = append(keys, k)
			}
			by[k] = append(by[k], op)
		}
		var out [][]porcupine.Operation
		for _, k := range keys {
			out = append(out, by[k])
		}
		return out
	},
	Init:  func() []any { return []any{storeState{floor: 1}} },
	Step:  storeStep,
	Equal: func(a, b any) bool { return a.(storeState) == b.(storeState) },
	DescribeOperation: func(input, output any) string {
		in := input.(Input)
		out := output.(Output)
		res := "?"
		if !out.Unknown {
			res = "∅"
			if out.Found {
				res = "found"
				if in.Op == "get" {
					res = fmt.Sprintf("%q", out.Value)
				}
			}
			if out.Version != 0 {
				res += fmt.Sprintf(" v%d", out.Version)
			}
			switch in.Op {
			case "cas", "casv", "create":
				res += fmt.Sprintf(" ok=%v", out.Succeeded)
			}
		}
		switch in.Op {
		case "get":
			return fmt.Sprintf("get(%s) -> %s", in.Key, res)
		case "put":
			return fmt.Sprintf("put(%s, %s) -> %s", in.Key, in.Value, res)
		case "delete":
			return fmt.Sprintf("delete(%s) -> %s", in.Key, res)
		case "cas":
			return fmt.Sprintf("cas(%s, %s -> %s) -> %s", in.Key, in.Expected, in.Value, res)
		case "casv":
			return fmt.Sprintf("casv(%s, v%d -> %s) -> %s", in.Key, in.ExpectVersion, in.Value, res)
		default:
			return fmt.Sprintf("create(%s, %s) -> %s", in.Key, in.Value, res)
		}
	},
	DescribeState: func(state any) string {
		s := state.(storeState)
		if !s.present {
			return "∅"
		}
		v := fmt.Sprintf("v%d", s.ver)
		if !s.known {
			v = fmt.Sprintf("v>=%d", s.ver)
		}
		return fmt.Sprintf("%q %s", s.value, v)
	},
}).ToModel()
