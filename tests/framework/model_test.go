package framework

import (
	"math"
	"testing"

	"github.com/anishathalye/porcupine"
)

func op(client int, call, ret int64, in Input, out Output) porcupine.Operation {
	return porcupine.Operation{ClientId: client, Input: in, Call: call, Output: out, Return: ret}
}

func TestModel(t *testing.T) {
	ok := []porcupine.Operation{
		op(0, 0, 10, Input{Op: "put", Key: "a", Value: "1"}, Output{}),
		op(1, 5, 15, Input{Op: "get", Key: "a"}, Output{Found: true, Value: "1"}),
		op(0, 20, 30, Input{Op: "cas", Key: "a", Expected: "1", ExpectPresent: true, Value: "2"}, Output{Found: true, Value: "1", Succeeded: true}),
		op(1, 31, 40, Input{Op: "delete", Key: "a"}, Output{Found: true, Value: "2"}),
		// An unknown write may never take effect.
		op(2, 41, math.MaxInt64, Input{Op: "put", Key: "a", Value: "3"}, Output{Unknown: true}),
		op(1, 50, 60, Input{Op: "get", Key: "a"}, Output{}),
	}
	if !porcupine.CheckOperations(KVModel, ok) {
		t.Fatal("linearizable history rejected")
	}
	bad := [][]porcupine.Operation{
		{ // stale read after a completed write
			op(0, 0, 10, Input{Op: "put", Key: "a", Value: "1"}, Output{}),
			op(1, 20, 30, Input{Op: "get", Key: "a"}, Output{}),
		},
		{ // a put that reports the wrong previous value
			op(0, 0, 10, Input{Op: "put", Key: "a", Value: "1"}, Output{}),
			op(0, 20, 30, Input{Op: "put", Key: "a", Value: "2"}, Output{Found: true, Value: "x"}),
		},
		{ // a CAS that succeeded although its comparison could not hold
			op(0, 0, 10, Input{Op: "put", Key: "a", Value: "1"}, Output{}),
			op(0, 20, 30, Input{Op: "cas", Key: "a", Expected: "9", ExpectPresent: true, Value: "2"}, Output{Found: true, Value: "1", Succeeded: true}),
		},
		{ // a write applied twice: a later read sees an overwritten value again
			op(0, 0, 10, Input{Op: "put", Key: "a", Value: "1"}, Output{}),
			op(0, 20, 30, Input{Op: "put", Key: "a", Value: "2"}, Output{Found: true, Value: "1"}),
			op(1, 40, 50, Input{Op: "get", Key: "a"}, Output{Found: true, Value: "1"}),
		},
	}
	for i, h := range bad {
		if porcupine.CheckOperations(KVModel, h) {
			t.Errorf("non-linearizable history %d accepted", i)
		}
	}
}
