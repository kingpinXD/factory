package codex

import "syscall"

func withoutAccessTime(st syscall.Stat_t) syscall.Stat_t {
	st.Atim = syscall.Timespec{}
	return st
}
