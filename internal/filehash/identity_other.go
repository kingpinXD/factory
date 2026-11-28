//go:build !darwin && !linux

package filehash

import (
	"errors"
	"os"
)

func fileIdentity(os.FileInfo) (identity, error) {
	return identity{}, errors.New("file identity unavailable")
}
