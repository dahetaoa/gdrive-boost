//go:build linux

package main

import (
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"

	"golang.org/x/sys/unix"
)

var directSpoolSeq atomic.Uint64

func newChunkSpool(dir string) (*os.File, error) {
	if fd, err := unix.MemfdCreate("gd-chunk", unix.MFD_CLOEXEC); err == nil {
		return os.NewFile(uintptr(fd), "gd-chunk"), nil
	}
	f, err := os.CreateTemp(dir, "gd-chunk-*.tmp")
	if err != nil {
		return nil, err
	}
	_ = os.Remove(f.Name())
	return f, nil
}

// newDirectChunkSpool creates an unlinked, pre-allocated O_DIRECT file in dir (0 bytes of kernel page cache).
// Falls back cleanly to newChunkSpool (memfd) if O_DIRECT is unsupported on the filesystem.
func newDirectChunkSpool(dir string, size int64) (*os.File, bool, error) {
	if dir != "" {
		p := filepath.Join(dir, fmt.Sprintf("gd-direct-%d-%d.tmp", os.Getpid(), directSpoolSeq.Add(1)))
		fd, err := unix.Open(p, unix.O_RDWR|unix.O_CREAT|unix.O_EXCL|unix.O_DIRECT|unix.O_CLOEXEC, 0600)
		if err == nil {
			_ = os.Remove(p)
			if size > 0 {
				_ = unix.Fallocate(fd, 0, 0, size)
			}
			return os.NewFile(uintptr(fd), p), true, nil
		}
	}
	f, err := newChunkSpool(dir)
	return f, false, err
}
