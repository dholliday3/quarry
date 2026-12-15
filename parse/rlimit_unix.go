//go:build unix

package parse

import "syscall"

// limitMemory caps the process's address space, so a runaway parse fails
// with an allocation error instead of exhausting the machine.
func limitMemory(bytes uint64) {
	// The Go runtime reserves address space beyond what it uses.
	lim := &syscall.Rlimit{Cur: bytes * 2, Max: bytes * 2}
	syscall.Setrlimit(syscall.RLIMIT_AS, lim)
}
