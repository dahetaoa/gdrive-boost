//go:build !linux

package main

import (
	"net"
	"syscall"
	"time"
)

func tcpWindowClamp(int) func(string, string, syscall.RawConn) error { return nil }

func tcpRTT(net.Conn) time.Duration { return 0 }

func setUnsentLimit(net.Conn, int) {}
