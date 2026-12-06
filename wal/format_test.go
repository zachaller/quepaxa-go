package wal

import (
	"encoding/binary"
	"hash/crc32"
	"testing"
)

func TestFrameCRCMatchesDefinition(t *testing.T) {
	for _, prev := range []uint32{0, 1, 0xdeadbeef, 0xffffffff} {
		lenType := []byte{3, 0, 0, 0, 7}
		data := []byte("abc")
		var b []byte
		b = binary.LittleEndian.AppendUint32(b, prev)
		b = append(b, lenType...)
		b = append(b, data...)
		if got, want := frameCRC(prev, lenType, data), crc32.Checksum(b, castagnoli); got != want {
			t.Fatalf("prev %#x: frameCRC = %#x, want %#x", prev, got, want)
		}
	}
	buf, data := make([]byte, 0, 64), []byte("x")
	if n := testing.AllocsPerRun(100, func() { appendFrame(buf[:0], 1, 2, data) }); n != 0 {
		t.Fatalf("appendFrame allocates %v times", n)
	}
}
