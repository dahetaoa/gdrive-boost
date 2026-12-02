//go:build !linux

package main

func punchHole(fd uintptr, off, length int64) error {
	return nil
}
