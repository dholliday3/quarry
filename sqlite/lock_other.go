//go:build !unix && !windows

package sqlite

import "os"

// lockFile does not lock on this platform (Plan 9, WebAssembly): run one
// process per file.
func lockFile(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
}

func unlockFile(f *os.File) error { return f.Close() }
