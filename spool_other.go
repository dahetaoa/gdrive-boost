//go:build !linux

package main

import "os"

func newChunkSpool(dir string) (*os.File, error) {
	f, err := os.CreateTemp(dir, "gd-chunk-*.tmp")
	if err != nil {
		return nil, err
	}
	_ = os.Remove(f.Name())
	return f, nil
}

func newDirectChunkSpool(dir string, _ int64) (*os.File, bool, error) {
	f, err := newChunkSpool(dir)
	return f, false, err
}
