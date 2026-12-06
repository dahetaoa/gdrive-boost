package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/netip"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
)

const warmOrigin = "www.googleapis.com:443"

type laneEndpoint struct {
	rttNs  atomic.Int64
	tcp    *http.Transport
	tls    *tls.Config
	tokens quic.TokenStore
	bus    *sharedUDPBus
}

type wireConn struct {
	protocol int
	origin   string
	rt       http.RoundTripper
	close    func() error
	failed   func() bool
	used     bool // protected by wireLane.mu
}

type wireLane struct {
	sessionCache tls.ClientSessionCache // QUIC modifies the selected ticket during resume; private to this lane
	budget       *requestBudget
	laneSpec
	endpoint      *laneEndpoint
	tun           Tunables
	mu            sync.Mutex // never acquired by the scheduler
	conn          *wireConn
	lastOrigin    string
	testTransport http.RoundTripper
}

func newLaneEndpoint(bus *sharedUDPBus, tc *tls.Config) *laneEndpoint {
	if tc == nil {
		tc = &tls.Config{MinVersion: tls.VersionTLS12}
	} else {
		tc = tc.Clone()
	}
	tc.ClientSessionCache = tls.NewLRUClientSessionCache(16)
	ep := &laneEndpoint{tls: tc, tokens: quic.NewLRUTokenStore(8, 8), bus: bus}
	if bus == nil {
		proto := new(http.Protocols)
		proto.SetHTTP1(true)
		proto.SetHTTP2(true)
		ep.tcp = &http.Transport{Protocols: proto, TLSClientConfig: tc, TLSHandshakeTimeout: DialTimeout, DisableCompression: true}

	}
	return ep
}

func (l *wireLane) connection(ctx context.Context, origin string, warm bool, rate float64) (*wireConn, bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !warm && origin != "" {
		l.lastOrigin = origin
	}
	if c := l.conn; c != nil {
		if !c.failed() && (c.origin == origin || warm) {
			reused := c.used
			if !warm {
				c.used = true
			}
			return c, reused, nil
		}
		_ = c.close()
		l.conn = nil
	}
	if l.testTransport != nil {
		c := &wireConn{protocol: 2, origin: origin, rt: l.testTransport, close: func() error { return nil }, failed: func() bool { return false }, used: !warm}
		l.conn = c
		return c, false, nil
	}
	ctx, cancel := context.WithTimeout(ctx, DialTimeout)
	defer cancel()
	var c *wireConn
	var err error
	if l.Track == TrackTCPv4 {
		c, err = l.dialTCP(ctx, origin, rate)
	} else {
		c, err = l.dialH3(ctx, origin)
	}
	if err == nil {
		c.used = !warm
		l.conn = c
	}
	return c, false, err
}

func (l *wireLane) dialTCP(ctx context.Context, origin string, rate float64) (*wireConn, error) {
	version := 1
	trace := &httptrace.ClientTrace{TLSHandshakeDone: func(s tls.ConnectionState, err error) {
		if err == nil && s.NegotiatedProtocol == "h2" {
			version = 2
		}
	}}
	tr := l.endpoint.tcp.Clone()
	window := receiveWindow(l.tun, rate, time.Duration(l.endpoint.rttNs.Load()))
	tr.HTTP2 = &http.HTTP2Config{MaxReceiveBufferPerStream: window, MaxReceiveBufferPerConnection: max(MiB, window+window/2)}
	dial := net.Dialer{Timeout: DialTimeout, KeepAlive: Keepalive, Control: tcpWindowClamp(max(l.tun.TCPClamp, window))}
	tr.DialContext = func(ctx context.Context, _, addr string) (net.Conn, error) {
		c, err := dial.DialContext(ctx, "tcp4", net.JoinHostPort(l.IP, hostPortOr443(addr)))
		if err == nil {
			if rtt := tcpRTT(c); rtt > 0 {
				l.endpoint.rttNs.Store(int64(rtt))
			}
		}
		return c, err
	}
	cc, err := tr.NewClientConn(httptrace.WithClientTrace(ctx, trace), "https", origin)
	if err != nil {
		return nil, err
	}
	return &wireConn{protocol: version, origin: origin, rt: cc, close: cc.Close, failed: func() bool { return cc.Err() != nil }}, nil
}

func (l *wireLane) dialH3(ctx context.Context, origin string) (*wireConn, error) {
	host, portString, err := net.SplitHostPort(origin)
	if err != nil {
		return nil, err
	}
	port, err := strconv.ParseUint(portString, 10, 16)
	if err != nil {
		return nil, err
	}
	ip, err := netip.ParseAddr(l.IP)
	if err != nil {
		return nil, err
	}
	qt, err := l.endpoint.bus.get()
	if err != nil {
		return nil, err
	}
	tc := l.endpoint.tls.Clone()
	if l.sessionCache == nil {
		l.sessionCache = tls.NewLRUClientSessionCache(1)
	}
	tc.ClientSessionCache = l.sessionCache
	tc.NextProtos = []string{http3.NextProtoH3}
	if tc.ServerName == "" {
		tc.ServerName = host
	}
	initStream := min(l.tun.QUICStream, max(uint64(256<<10), l.tun.QUICStream/2))
	initConn := min(l.tun.QUICConn, max(uint64(512<<10), l.tun.QUICConn/2))
	cfg := &quic.Config{HandshakeIdleTimeout: DialTimeout, MaxIdleTimeout: 3 * Keepalive, KeepAlivePeriod: Keepalive, TokenStore: l.endpoint.tokens,
		InitialStreamReceiveWindow: initStream, MaxStreamReceiveWindow: l.tun.QUICStream,
		InitialConnectionReceiveWindow: initConn, MaxConnectionReceiveWindow: l.tun.QUICConn,
	}
	addr := net.UDPAddrFromAddrPort(netip.AddrPortFrom(ip, uint16(port)))
	q, err := qt.Dial(ctx, addr, tc, cfg)
	if err != nil {
		return nil, err
	}
	h := (&http3.Transport{DisableCompression: true}).NewClientConn(q)
	return &wireConn{protocol: 3, origin: origin, rt: h, failed: func() bool { return q.Context().Err() != nil }, close: func() error { return q.CloseWithError(0, "") }}, nil
}

func (l *wireLane) close() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.conn != nil {
		_ = l.conn.close()
		l.conn = nil
	}
}

func (l *wireLane) keepalive(ctx context.Context, rate float64) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, DialTimeout)
	defer cancel()
	if l.testTransport != nil {
		return false, nil
	}
	origin := warmOrigin
	l.mu.Lock()
	if l.lastOrigin != "" {
		origin = l.lastOrigin
	}
	l.mu.Unlock()
	c, _, err := l.connection(ctx, origin, true, rate)
	if err != nil {
		return false, err
	}
	// NewClientConn and QUIC Dial have already completed their handshake.
	// Transport keepalives avoid spending account requests just to hold a lane.
	return c.protocol == 1, nil
}

func (l *wireLane) primeWindow(ctx context.Context, n int64, rate float64) (int64, time.Duration, error) {
	ctx, cancel := context.WithTimeout(ctx, DialTimeout)
	defer cancel()
	c, _, err := l.connection(ctx, warmOrigin, true, rate)
	if err != nil || c.origin != warmOrigin {
		return 0, 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+warmOrigin+"/discovery/v1/apis/youtube/v3/rest", nil)
	if err != nil {
		return 0, 0, err
	}
	req.Header.Set("Accept-Encoding", "identity")
	req.Header.Set("Range", fmt.Sprintf("bytes=0-%d", n-1))
	l.budget.notePublic()
	resp, err := c.rt.RoundTrip(req)
	if err != nil {
		return 0, 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 && resp.StatusCode != 206 {
		return 0, 0, fmt.Errorf("priming status %d", resp.StatusCode)
	}
	start := time.Now()
	got, err := io.Copy(io.Discard, io.LimitReader(resp.Body, n))
	return got, time.Since(start), err
}

func tlsOrigin(req *http.Request) string {
	return net.JoinHostPort(req.URL.Hostname(), hostPortOr443(req.URL.Host))
}

func receiveWindow(t Tunables, rate float64, rtt time.Duration) int {
	if rtt <= 0 || rate <= 0 {
		return t.H2Floor
	}
	return max(t.H2Floor, min(t.H2Stream, int(2*rate*rtt.Seconds())))
}

func quicWindows(t Tunables, h3Only bool) (stream, conn uint64) {
	stream, conn = t.QUICStream, t.QUICConn
	if h3Only {
		stream = max(stream, min(uint64(3*MiB), stream*2))
		conn = max(conn, min(uint64(6*MiB), conn*2))
	}
	return stream, conn
}

// Only warm packets and real Range requests use this pool. Warm requests do
// not feed the throughput score or the Drive request limiter.
func laneRoster(config Config, t Tunables, files map[TrackKind][]string, buses map[TrackKind]*sharedUDPBus, prev []*wireLane, id *uint64) []*wireLane {
	var out []*wireLane
	old := make(map[nodeKey][]*wireLane)
	for _, l := range prev {
		k := nodeKey{l.Track, l.IP}
		old[k] = append(old[k], l)
	}
	h3Only := config.TCPWorkers <= 0 || len(files[TrackTCPv4]) == 0
	t.QUICStream, t.QUICConn = quicWindows(t, h3Only)
	for _, tr := range []TrackKind{TrackTCPv4, TrackH3v6, TrackH3v4} {
		ips := files[tr]
		if len(ips) == 0 {
			continue
		}
		count, perIP := config.TCPWorkers, config.TCPWarmConns
		if tr == TrackH3v4 {
			count, perIP = config.H3v4Workers, config.H3Lanes
		}
		if tr == TrackH3v6 {
			count, perIP = config.H3v6Workers, config.H3Lanes
		}
		count = min(count, config.MaxSlots)
		for i := 0; i < count && i < len(ips)*perIP; i++ {
			ip := ips[i%len(ips)]
			k := nodeKey{tr, ip}
			prior := old[k]
			layer := i / len(ips)
			if layer < len(prior) {
				prior[layer].tun.QUICStream, prior[layer].tun.QUICConn = t.QUICStream, t.QUICConn
				out = append(out, prior[layer])
				continue
			}
			var ep *laneEndpoint
			if len(prior) > 0 {
				ep = prior[0].endpoint
			} else {
				ep = newLaneEndpoint(buses[tr], nil)
			}
			*id++
			l := &wireLane{laneSpec: laneSpec{ID: *id, IP: ip, Track: tr}, endpoint: ep, tun: t}
			old[k] = append(old[k], l)
			out = append(out, l)
		}
	}
	return out
}
