//go:build linux

package main

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

type memSpool struct{ *os.File }

func openMemSpool(size int64) (*memSpool, error) {
	fd, err := unix.MemfdCreate("gd-ram-spool", unix.MFD_CLOEXEC)
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), "gd-ram-spool")
	if err = f.Truncate(size); err != nil {
		f.Close()
		return nil, err
	}
	return &memSpool{f}, nil
}

func (s *memSpool) Send(w io.Writer, span Span) (int64, bool, error) {
	if _, err := s.Seek(span.Lo, io.SeekStart); err != nil {
		return 0, false, fmt.Errorf("%w: %v", errSpoolIO, err)
	}
	_, filePath := w.(io.ReaderFrom)
	n, err := io.CopyN(w, s.File, span.Len())
	if err == io.EOF {
		err = fmt.Errorf("%w: unexpected EOF", errSpoolIO)
	}
	return n, filePath, err
}
func (s *memSpool) Reclaim(span Span) error {
	if err := alignedReclaim(span); err != nil {
		return err
	}
	if span.Len() == 0 {
		return nil
	}
	for {
		err := unix.Fallocate(int(s.Fd()), unix.FALLOC_FL_PUNCH_HOLE|unix.FALLOC_FL_KEEP_SIZE, span.Lo, span.Len())
		if err != unix.EINTR {
			return err
		}
	}
}
func detectSpool() spoolFactory {
	f, err := openMemSpool(spoolBlock)
	if err != nil {
		return spoolFactory{"heap-blocks", func(int64) (Spool, error) { return heapSpool(), nil }}
	}
	defer f.Close()
	setting, err := os.ReadFile("/sys/kernel/mm/transparent_hugepage/shmem_enabled")
	// Unknown policy is conservative. On kernels without THP the knob is absent.
	safe := err == nil && safeShmemPolicy(string(setting), pmdSize())
	if safe && spoolBlock%os.Getpagesize() == 0 {
		buf := make([]byte, spoolBlock)
		buf[0], buf[len(buf)-1] = 42, 42
		var before, after unix.Stat_t
		if n, err := f.WriteAt(buf, 0); err == nil && n == len(buf) && unix.Fstat(int(f.Fd()), &before) == nil && before.Blocks > 0 && f.Reclaim(Span{0, spoolBlock}) == nil && unix.Fstat(int(f.Fd()), &after) == nil && after.Blocks == 0 {
			return spoolFactory{"sparse-memfd", func(n int64) (Spool, error) { return openMemSpool(n) }}
		}
	}
	return spoolFactory{"segmented-memfd", func(int64) (Spool, error) {
		return newSegmentedSpool(func() (spoolSegment, error) { return openMemSpool(spoolBlock) }), nil
	}}
}

func memoryLimit() int64 {
	var si unix.Sysinfo_t
	var size int64
	if unix.Sysinfo(&si) == nil {
		size = int64(si.Totalram) * int64(si.Unit)
	}
	// Unified cgroup limits may be inherited from ancestors.
	if groups, err := os.ReadFile("/proc/self/cgroup"); err == nil {
		for _, line := range strings.Split(string(groups), "\n") {
			rel, ok := strings.CutPrefix(line, "0::")
			if !ok {
				continue
			}
			root := "/sys/fs/cgroup"
			for p := filepath.Join(root, rel); strings.HasPrefix(p, root); p = filepath.Dir(p) {
				if v, err := os.ReadFile(filepath.Join(p, "memory.max")); err == nil {
					if lim, err := strconv.ParseInt(strings.TrimSpace(string(v)), 10, 64); err == nil && lim > 0 && (size == 0 || lim < size) {
						size = lim
					}
				}
				if p == root {
					break
				}
			}
		}
	}
	return size
}

func pmdSize() int64 {
	raw, err := os.ReadFile("/sys/kernel/mm/transparent_hugepage/hpage_pmd_size")
	if err != nil {
		return 0
	}
	n, _ := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64)
	return n
}

func safeShmemPolicy(setting string, pmd int64) bool {
	for _, policy := range []string{"[never]", "[deny]", "[advise]"} {
		if strings.Contains(setting, policy) {
			return true
		}
	}
	return (strings.Contains(setting, "[always]") || strings.Contains(setting, "[within_size]")) && pmd > 0 && spoolBlock%pmd == 0
}
