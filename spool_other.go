//go:build !linux

package main

func detectSpool() spoolFactory {
	return spoolFactory{"heap-blocks", func(int64) (Spool, error) { return heapSpool(), nil }}
}
func memoryLimit() int64 { return 0 }
