package filehash

import (
	"errors"
	"os"
	"syscall"
	"time"
)

func fileIdentity(info os.FileInfo) (identity, error) {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return identity{}, errors.New("file identity unavailable")
	}
	return identity{device: uint64(st.Dev), inode: st.Ino, size: info.Size(), mode: info.Mode(), modified: info.ModTime(), changed: time.Unix(st.Ctimespec.Sec, st.Ctimespec.Nsec)}, nil
}
