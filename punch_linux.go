//go:build linux

package main

import "golang.org/x/sys/unix"

func punchHole(fd uintptr, off, length int64) error {
	// Drop spool file page-cache pages immediately so cgroup file cache stays lean on 2 GiB VMs.
	// Uses golang.org/x/sys/unix so syscall numbers are architecture-safe (amd64/arm64/etc.).
	_ = unix.Fadvise(int(fd), off, length, unix.FADV_DONTNEED)
	return unix.Fallocate(int(fd), unix.FALLOC_FL_PUNCH_HOLE|unix.FALLOC_FL_KEEP_SIZE, off, length)
}
