//go:build !linux

package main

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
	return osProcMetrics{}
}
