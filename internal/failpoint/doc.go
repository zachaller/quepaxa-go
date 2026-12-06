// Package failpoint provides named injection points for fault testing.
//
// Calls to Inject compile to nothing unless the binary is built with the
// `failpoints` build tag. With the tag, failpoints are armed from the
// QUEPAXA_FAILPOINTS environment variable ("name=spec;name=spec") or at
// run time with Enable (the server exposes this over HTTP).
//
// A spec is `[P%][N*]action`: the action fires with probability P percent
// (default 100) after the first N-1 hits are skipped (default 1). Actions:
//
//	exit        terminate the process immediately (models a crash at that point)
//	panic       panic
//	sleep(MS)   sleep MS milliseconds
//	off         disarm
package failpoint
