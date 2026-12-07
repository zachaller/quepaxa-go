package framework

import (
	"fmt"

	"github.com/anishathalye/porcupine"
)

// Input is a KV operation in a history.
type Input struct {
	Op            string // put, get, delete, cas
	Key           string
	Value         string
	Expected      string
	ExpectPresent bool
	ExpectVersion uint64 // store traffic: casv
	// Epoch: store traffic over memberships that may restart the store
	// (see StoreDriver.EpochOf). Histories are checked per epoch.
	Epoch uint64
}

// Output is an operation's observed result.
type Output struct {
	// Unknown: a write whose outcome the client does not know. It may have
	// taken effect at any point after its call, or never.
	Unknown   bool
	Found     bool
	Value     string
	Succeeded bool
	// Version: store traffic only (see StoreModel).
	Version uint64
}

type kvState struct {
	present bool
	value   string
}

// KVModel is the sequential specification of the KV store, partitioned by
// key. Writes report the previous value, which the model checks too.
var KVModel = porcupine.Model{
	Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
		byKey := map[string][]porcupine.Operation{}
		var keys []string
		for _, op := range history {
			k := op.Input.(Input).Key
			if _, ok := byKey[k]; !ok {
				keys = append(keys, k)
			}
			byKey[k] = append(byKey[k], op)
		}
		var out [][]porcupine.Operation
		for _, k := range keys {
			out = append(out, byKey[k])
		}
		return out
	},
	Init: func() any { return kvState{} },
	Step: func(state, input, output any) (bool, any) {
		s := state.(kvState)
		in := input.(Input)
		out := output.(Output)
		prevOK := out.Unknown || (out.Found == s.present && (!s.present || out.Value == s.value))
		switch in.Op {
		case "get":
			return prevOK, s
		case "put":
			return prevOK, kvState{present: true, value: in.Value}
		case "delete":
			return prevOK, kvState{}
		case "cas":
			holds := s.present == in.ExpectPresent && (!s.present || s.value == in.Expected)
			if !out.Unknown && out.Succeeded != holds {
				return false, s
			}
			if holds {
				return prevOK, kvState{present: true, value: in.Value}
			}
			return prevOK, s
		}
		return false, s
	},
	DescribeOperation: func(input, output any) string {
		in := input.(Input)
		out := output.(Output)
		res := "?"
		if !out.Unknown {
			res = "∅"
			if out.Found {
				res = fmt.Sprintf("%q", out.Value)
			}
			if in.Op == "cas" {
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
		default:
			exp := "absent"
			if in.ExpectPresent {
				exp = in.Expected
			}
			return fmt.Sprintf("cas(%s, %s -> %s) -> %s", in.Key, exp, in.Value, res)
		}
	},
	DescribeState: func(state any) string {
		s := state.(kvState)
		if !s.present {
			return "∅"
		}
		return fmt.Sprintf("%q", s.value)
	},
}
