//go:build unix

package parse

import "syscall"

// limitMemory caps the memory the process maps for writing (RLIMIT_DATA:
// on Linux the heap, thread stacks and the runtime's own tables) at bytes,
// so a runaway parse fails with an allocation error instead of exhausting
// the machine. It does not cap address space the Go runtime only reserves,
// which is far more than it uses and varies from run to run: a cap on that
// (RLIMIT_AS) made small limits fail at random. Address space keeps only a
// generous backstop. Some systems (macOS) do not enforce RLIMIT_DATA; the
// Go heap limit the child also sets still keeps it near its limit.
func limitMemory(bytes uint64) {
	syscall.Setrlimit(syscall.RLIMIT_DATA, &syscall.Rlimit{Cur: bytes, Max: bytes})
	as := max(4*bytes, 4<<30)
	syscall.Setrlimit(syscall.RLIMIT_AS, &syscall.Rlimit{Cur: as, Max: as})
}
