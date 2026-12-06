//go:build !race

package wal

// raceEnabled reports whether the race detector is on; slow randomized
// tests run fewer iterations under it.
const raceEnabled = false
