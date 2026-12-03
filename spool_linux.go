//go:build linux

package main

import (
	"os"

	"golang.org/x/sys/unix"
)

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
