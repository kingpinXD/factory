package codex

import "syscall"

func withoutAccessTime(st syscall.Stat_t) syscall.Stat_t {
	st.Atimespec = syscall.Timespec{}
	return st
}
