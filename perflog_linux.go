//go:build linux

package main

import (
	"bytes"
	"os"
	"strconv"

	"golang.org/x/sys/unix"
)

type osProcMetrics struct {
	UserSec        float64
	SysSec         float64
	MaxRSSKiB      int64
	VolCtxSw       int64
	InvolCtxSw     int64
	MinFlt         int64
	MajFlt         int64
	VmRSSKiB       int64
	VmHWMKiB       int64
	RssAnonKiB     int64
	RssFileKiB     int64
	RssShmemKiB    int64
	Threads        int64
	DiskReadBytes  int64
	DiskWriteBytes int64
	SysReadBytes   int64
	SysWriteBytes  int64
	OpenFDs        int
	HasIO          bool
}

func readOSProcMetrics() osProcMetrics {
	var m osProcMetrics
	var ru unix.Rusage
	if err := unix.Getrusage(unix.RUSAGE_SELF, &ru); err == nil {
		m.UserSec = float64(ru.Utime.Sec) + float64(ru.Utime.Usec)/1e6
		m.SysSec = float64(ru.Stime.Sec) + float64(ru.Stime.Usec)/1e6
		m.MaxRSSKiB = ru.Maxrss
		m.VolCtxSw = ru.Nvcsw
		m.InvolCtxSw = ru.Nivcsw
		m.MinFlt = ru.Minflt
		m.MajFlt = ru.Majflt
	}
	if raw, err := os.ReadFile("/proc/self/status"); err == nil {
		for len(raw) > 0 {
			var line []byte
			if idx := bytes.IndexByte(raw, '\n'); idx >= 0 {
				line, raw = raw[:idx], raw[idx+1:]
			} else {
				line, raw = raw, nil
			}
			colon := bytes.IndexByte(line, ':')
			if colon <= 0 {
				continue
			}
			key := line[:colon]
			val := bytes.TrimSpace(line[colon+1:])
			switch string(key) {
			case "VmRSS":
				m.VmRSSKiB = parseProcLeadingInt(val)
			case "VmHWM":
				m.VmHWMKiB = parseProcLeadingInt(val)
			case "RssAnon":
				m.RssAnonKiB = parseProcLeadingInt(val)
			case "RssFile":
				m.RssFileKiB = parseProcLeadingInt(val)
			case "RssShmem":
				m.RssShmemKiB = parseProcLeadingInt(val)
			case "Threads":
				m.Threads = parseProcLeadingInt(val)
			}
		}
	}
	if raw, err := os.ReadFile("/proc/self/io"); err == nil {
		m.HasIO = true
		for len(raw) > 0 {
			var line []byte
			if idx := bytes.IndexByte(raw, '\n'); idx >= 0 {
				line, raw = raw[:idx], raw[idx+1:]
			} else {
				line, raw = raw, nil
			}
			colon := bytes.IndexByte(line, ':')
			if colon <= 0 {
				continue
			}
			key := line[:colon]
			val := bytes.TrimSpace(line[colon+1:])
			switch string(key) {
			case "rchar":
				m.SysReadBytes = parseProcLeadingInt(val)
			case "wchar":
				m.SysWriteBytes = parseProcLeadingInt(val)
			case "read_bytes":
				m.DiskReadBytes = parseProcLeadingInt(val)
			case "write_bytes":
				m.DiskWriteBytes = parseProcLeadingInt(val)
			}
		}
	}
	if f, err := os.Open("/proc/self/fd"); err == nil {
		if names, derr := f.Readdirnames(-1); derr == nil {
			// Subtract 1 for the directory fd itself.
			m.OpenFDs = max(0, len(names)-1)
		}
		_ = f.Close()
	}
	return m
}

func parseProcLeadingInt(b []byte) int64 {
	end := 0
	for end < len(b) && b[end] >= '0' && b[end] <= '9' {
		end++
	}
	if end == 0 {
		return 0
	}
	v, _ := strconv.ParseInt(string(b[:end]), 10, 64)
	return v
}
