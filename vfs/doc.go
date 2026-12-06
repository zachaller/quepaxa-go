// Package vfs is a small filesystem abstraction used by the storage layer so
// that durability-critical code can be exercised under simulated power loss
// and injected I/O faults.
//
// Three implementations are provided:
//
//   - Default, backed by the operating system. Lock uses flock(2) where
//     available.
//   - MemFS (NewMem), an in-memory filesystem with a precise model of what
//     survives a power failure. Data written to a file is volatile until
//     File.Sync; namespace operations (file creation, directory creation,
//     Rename, Remove) are volatile until FS.SyncDir of the parent directory.
//     MemFS.CrashClone produces the filesystem as it would be found after a
//     crash: by default exactly the durable state, or, with a seeded
//     generator, the durable state plus a random prefix of each file's
//     unsynced appends (optionally with the last sector torn) and a random
//     prefix of the unsynced namespace operations. Synced data is never
//     lost or altered by a crash.
//   - NewFaulty, a wrapper that consults an Injector before each operation
//     and can fail it (with failed writes optionally persisting a prefix of
//     their buffer). RandomInjector and CountInjector cover the common
//     cases; InjectorFunc adapts arbitrary test logic.
//
// The contract implemented by code written against FS should therefore be:
// Sync a file before relying on its contents, SyncDir its directory before
// relying on its existence (or on a rename or removal), and treat any Sync
// or SyncDir error as fatal, because the kernel may already have dropped
// the dirty data it failed to write.
package vfs
