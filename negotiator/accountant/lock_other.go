//go:build !unix

package accountant

import "os"

// lockDir opens path without locking it: the local store is unix-only (the
// collection it holds is memory-mapped), so there is nothing to protect here.
func lockDir(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
}
