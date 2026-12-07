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

func TestStoreModel(t *testing.T) {
	inf := int64(math.MaxInt64)
	ok := [][]porcupine.Operation{
		{
			op(0, 0, 10, Input{Op: "create", Key: "a", Value: "1"}, Output{Succeeded: true, Version: 3}),
			op(1, 5, 15, Input{Op: "get", Key: "a"}, Output{Found: true, Value: "1", Version: 3}),
			op(0, 20, 30, Input{Op: "casv", Key: "a", ExpectVersion: 3, Value: "2"}, Output{Found: true, Succeeded: true, Version: 7}),
			op(1, 31, 40, Input{Op: "cas", Key: "a", Expected: "1", Value: "x"}, Output{Found: true, Version: 7}),
			op(1, 41, 50, Input{Op: "delete", Key: "a"}, Output{Found: true}),
			op(1, 51, 60, Input{Op: "get", Key: "a"}, Output{}),
		},
		{ // an unknown put makes the version unknown until a read reports it
			op(0, 0, 10, Input{Op: "put", Key: "a", Value: "1"}, Output{Version: 2}),
			op(1, 11, inf, Input{Op: "put", Key: "a", Value: "2"}, Output{Unknown: true}),
			op(0, 20, 30, Input{Op: "get", Key: "a"}, Output{Found: true, Value: "2", Version: 9}),
			op(0, 31, 40, Input{Op: "casv", Key: "a", ExpectVersion: 9, Value: "3"}, Output{Found: true, Succeeded: true, Version: 12}),
		},
		{ // an unknown casv on an unknown version may have applied...
			op(1, 0, inf, Input{Op: "put", Key: "a", Value: "1"}, Output{Unknown: true}),
			op(2, 1, inf, Input{Op: "casv", Key: "a", ExpectVersion: 5, Value: "2"}, Output{Unknown: true}),
			op(0, 20, 30, Input{Op: "get", Key: "a"}, Output{Found: true, Value: "2", Version: 8}),
		},
		{ // ...or not
			op(1, 0, inf, Input{Op: "put", Key: "a", Value: "1"}, Output{Unknown: true}),
			op(2, 1, inf, Input{Op: "casv", Key: "a", ExpectVersion: 5, Value: "2"}, Output{Unknown: true}),
			op(0, 20, 30, Input{Op: "get", Key: "a"}, Output{Found: true, Value: "1", Version: 4}),
		},
	}
	for i, h := range ok {
		if !porcupine.CheckOperations(StoreModel, h) {
			t.Errorf("linearizable history %d rejected", i)
		}
	}
	bad := [][]porcupine.Operation{
		{ // a version that goes backwards
			op(0, 0, 10, Input{Op: "put", Key: "a", Value: "1"}, Output{Version: 5}),
			op(0, 20, 30, Input{Op: "put", Key: "a", Value: "2"}, Output{Found: true, Version: 4}),
		},
		{ // a read that reports another version for the same write
			op(0, 0, 10, Input{Op: "put", Key: "a", Value: "1"}, Output{Version: 5}),
			op(1, 20, 30, Input{Op: "get", Key: "a"}, Output{Found: true, Value: "1", Version: 6}),
		},
		{ // a casv that succeeded on the wrong version
			op(0, 0, 10, Input{Op: "put", Key: "a", Value: "1"}, Output{Version: 5}),
			op(0, 20, 30, Input{Op: "casv", Key: "a", ExpectVersion: 4, Value: "2"}, Output{Found: true, Succeeded: true, Version: 8}),
		},
		{ // a casv that failed although the version matched
			op(0, 0, 10, Input{Op: "put", Key: "a", Value: "1"}, Output{Version: 5}),
			op(0, 20, 30, Input{Op: "casv", Key: "a", ExpectVersion: 5, Value: "2"}, Output{Found: true, Version: 5}),
		},
		{ // create on a present key
			op(0, 0, 10, Input{Op: "put", Key: "a", Value: "1"}, Output{Version: 5}),
			op(0, 20, 30, Input{Op: "create", Key: "a", Value: "2"}, Output{Succeeded: true, Version: 6}),
		},
		{ // a stale read
			op(0, 0, 10, Input{Op: "put", Key: "a", Value: "1"}, Output{Version: 5}),
			op(0, 20, 30, Input{Op: "put", Key: "a", Value: "2"}, Output{Found: true, Version: 6}),
			op(1, 40, 50, Input{Op: "get", Key: "a"}, Output{Found: true, Value: "1", Version: 5}),
		},
	}
	for i, h := range bad {
		if porcupine.CheckOperations(StoreModel, h) {
			t.Errorf("non-linearizable history %d accepted", i)
		}
	}
}
