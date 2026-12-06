package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"sync/atomic"
	"time"
)

func downloadPath(req *http.Request) bool {
	if !strings.HasPrefix(req.URL.Path, "/drive/v3/files/") || req.URL.Query().Get("alt") != "media" {
		return false
	}
	req.URL.Path = "/download" + req.URL.Path
	if req.URL.RawPath != "" {
		req.URL.RawPath = "/download" + req.URL.RawPath
	}
	return true
}

func (d *schedulerRuntime) attempt(a *activeWire, link cachedLink) {
	s := a.session
	started := time.Now()
	var bodyEnd time.Time
	var ttfb, creditWait time.Duration
	var reused, h1 bool
	result := attemptResult{Kind: resultOK}
	pos := a.lease.Span.Lo
	s.perf.RecordDispatch()
	defer func() {
		// Includes private probe bytes discarded before a header is published,
		// takeover skips and drains. Replaying the winning probe is not a read.
		written := max(int64(0), pos-max(a.lease.Span.Lo, a.skip.Load()))
		s.discardedDupBytes.Add(max(int64(0), result.Read-written))
		a.cancel()
		outcome := OutcomeOK
		switch result.Kind {
		case resultCanceled:
			outcome = OutcomeCanceled
		case resultAuth, resultRate, resultBusiness, resultServer, resultPath:
			outcome = OutcomeUpstreamErr
			s.perf.RecordUpstreamError(result.Status, result.Reason)
		case resultIntegrity:
			s.b.metaCache.invalidate(s.reqPath)
			s.b.linkCache.invalidate(s.reqPath)
			outcome = OutcomeError
		case resultTransport, resultLocal:
			outcome = OutcomeError
		}
		if reused {
			s.reusedConnsCnt.Add(1)
		}
		end := bodyEnd
		if end.IsZero() {
			end = time.Now()
		}
		bodyDur := max(0, end.Sub(started)-ttfb-creditWait)
		result.BodyTime = bodyDur
		s.perf.RecordAttemptResult(AttemptRecord{Track: a.lane.Track, IP: a.lane.IP, Outcome: outcome, Reused: reused, BytesRead: result.Read, TTFBMs: float64(ttfb) / float64(time.Millisecond), BodyDurS: bodyDur.Seconds(), TotalDurS: time.Since(started).Seconds(), HTTPStatus: result.Status, IsSpeculative: a.lease.Hedge, IsRetry: a.lease.Retry})
		d.send(Event{Kind: evTerminal, Session: s.id, ID: a.lease.ID, To: pos, Result: result})
	}()
	req, err := http.NewRequestWithContext(a.ctx, http.MethodGet, link.URL, nil)
	if err != nil {
		result = attemptResult{Kind: resultLocal, Message: "invalid validated upstream URL"}
		return
	}
	req.Header = http.Header(link.Header).Clone()
	if req.Header == nil {
		req.Header = make(http.Header)
	}
	req.Header.Set("Accept-Encoding", "identity")
	req.Header.Set("User-Agent", "Mozilla/5.0 gdrive-boost")
	alternative := !s.b.oldDrivePath.Load() && downloadPath(req)
	a.dialed.Store(false)
	conn, reusedConn, err := a.lane.connection(a.ctx, tlsOrigin(req), false, a.lease.Rate)
	reused = reusedConn
	if err != nil {
		result = transportResult(a.ctx, err, true)
		result.Dial = true
		return
	}
	a.dialed.Store(true)
	h1 = conn.protocol == 1
	wireStart := a.lease.Span.Lo
	wireEnd := a.lease.Span.Hi
	if maxEnd := s.size - s.base; maxEnd > wireEnd {
		wireEnd = min(maxEnd, wireEnd+TailPad)
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", s.base+wireStart, s.base+wireEnd-1))
	a.waitingBudget.Store(true)
	err = a.lane.budget.waitFor(a.ctx, s.id, a.lease.Span.Lo, func() wirePriority {
		if a.lease.Hedge {
			if a.lease.Span.Lo <= s.view().Ready {
				return wireRescue
			}
			return wireSpec
		}
		if a.lease.Span.Lo <= s.view().Ready {
			return wireHead
		}
		if a.lease.Prefetch {
			return wireSpec
		}
		return wireNormal
	})
	a.waitingBudget.Store(false)
	if err != nil {
		result = transportResult(a.ctx, err, false)
		if errors.Is(err, errSpecSuppressed) {
			result.Kind = resultCanceled
		}
		return
	}
	wireSent := time.Now()
	a.sentAt.Store(wireSent.UnixNano())
	resp, err := conn.rt.RoundTrip(req)
	if err != nil {
		result = transportResult(a.ctx, err, conn.failed())
		return
	}
	defer resp.Body.Close()
	ttfb = time.Since(started)
	err = validateUpstreamRange(resp, s.base+wireStart, s.base+wireEnd-1, s.size, nil)
	if alternative && (resp.StatusCode != http.StatusPartialContent || err != nil) {
		// A failed alternate-path attempt is followed by a newly scheduled
		// request. This charges the global limiter for the second request too.
		var api *upstreamAPIError
		fallback := err == nil || errors.Is(err, errIntegrityMismatch) ||
			errors.As(err, &api) && api.Status != 401 && api.Status != 429 && !(api.Status == 403 && api.Retryable)
		if fallback {
			if s.b.oldDrivePath.CompareAndSwap(false, true) {
				log.Print("[upstream] alternate media path failed; using original Drive path")
			}
			result = attemptResult{Kind: resultPath, Connection: h1}
			return
		}
	}
	if err == nil {
		err = checkUpstreamETag(resp, &s.etag)
	}
	if err != nil {
		result = classifyAttempt(err, h1)
		if result.Kind == resultRate {
			if a.lane.budget != nil {
				result.RetryAfter = a.lane.budget.quotaRejected(wireSent, result.RetryAfter, result.QuotaUntil)
			}
		}
		return
	}
	s.firstUpHeaderNs.CompareAndSwap(0, time.Now().UnixNano())

	pooled := d.buf.Get().(*[]byte)
	defer d.buf.Put(pooled)
	buf := *pooled
	canceled := func() bool {
		if a.ctx.Err() != nil {
			result.Kind = resultCanceled
			result.Connection = h1
			return true
		}
		return false
	}
	account := func(got int) {
		if got > 0 {
			result.Read += int64(got)
			s.upstreamReadBytes.Add(int64(got))
			if a.lease.Retry {
				s.retryBytes.Add(int64(got))
			}
			if a.lease.Hedge {
				s.speculativeBytes.Add(int64(got))
			}
			switch a.lane.Track {
			case TrackTCPv4:
				s.tcpCommittedBytes.Add(int64(got))
			case TrackH3v4:
				s.h3v4BodyBytes.Add(int64(got))
			case TrackH3v6:
				s.h3v6BodyBytes.Add(int64(got))
			}
		}
	}
	var probe bytes.Reader
	var probeCharge *stagingCharge
	defer func() { probeCharge.release() }()
	if n := a.lease.BodyProbe; n > 0 {
		probeCharge = d.chargeStaging(s, n)
		if probeCharge == nil {
			result.Kind = resultCanceled
			return
		}
		prefix := make([]byte, n)
		got, err := io.ReadFull(resp.Body, prefix)
		account(got)
		if err != nil {
			prior := result.Read
			result = transportResult(a.ctx, err, conn.failed() || h1)
			result.Read = prior
			return
		}
		probe.Reset(prefix)
	}
	d.send(Event{Kind: evHeader, Session: s.id, ID: a.lease.ID, TTFB: started.Add(ttfb).Sub(wireSent), Reused: reused, H1: h1})
	read := func(n int64) (int, error) {
		dst := buf[:min(n, int64(len(buf)))]
		if probe.Len() > 0 {
			got, err := probe.Read(dst)
			if probe.Len() == 0 {
				probe.Reset(nil)
				probeCharge.release()
				probeCharge = nil
			}
			return got, err
		}
		got, err := resp.Body.Read(dst)
		account(got)
		return got, err
	}
	wirePos := pos
	defer func() { pos = max(pos, a.skip.Load()) }()
	var emptyReads int
	for {
		if canceled() {
			return
		}
		stop := a.stop.Load()
		if pos >= stop {
			if bodyEnd.IsZero() {
				bodyEnd = time.Now()
			}
			rem := wireEnd - wirePos
			if rem > 0 && rem <= DrainMax {
				var drainTimedOut atomic.Bool
				timer := time.AfterFunc(DrainTimeout, func() {
					drainTimedOut.Store(true)
					a.cancel()
				})
				var rerr error
				for rem > 0 {
					var n int
					n, rerr = read(rem)
					result.Drain += int64(n)
					rem -= int64(n)
					if rerr != nil || n == 0 {
						break
					}
				}
				if rem == 0 && (rerr == nil || rerr == io.EOF) {
					var extra [1]byte
					extraN, eerr := resp.Body.Read(extra[:])
					if extraN > 0 {
						timer.Stop()
						result.Read += int64(extraN)
						s.upstreamReadBytes.Add(int64(extraN))
						result.Kind = resultIntegrity
						result.Message = "upstream sent bytes beyond declared range"
						result.Connection = h1
						return
					}
					rerr = eerr
				}
				timer.Stop()
				if a.ctx.Err() != nil && !drainTimedOut.Load() && s.ctx.Err() != nil {
					result.Kind = resultCanceled
				}
				result.Connection = h1 && (rem != 0 || rerr != io.EOF)
			} else if h1 && rem > 0 {
				result.Connection = true
			}

			return
		}
		// until is published after skip. Read in that order so an advancing
		// permit can never be observed with an older takeover offset.
		until := min(a.until.Load(), stop)
		skip := a.skip.Load()
		if until <= wirePos {
			wait := time.Now()
			select {
			case <-a.wake:
				creditWait += time.Since(wait)
				continue
			case <-a.ctx.Done():
				creditWait += time.Since(wait)
				canceled()
				return
			}
		}
		wanted := until - wirePos
		if wirePos < skip {
			wanted = min(wanted, skip-wirePos)
		}
		n, rerr := read(wanted)
		if n == 0 && rerr == nil {
			emptyReads++
			if emptyReads >= 100 {
				rerr = io.ErrNoProgress
			}
		} else {
			emptyReads = 0
		}
		if n > 0 {
			if wirePos < skip {
				wirePos += int64(n)
				pos = wirePos
			} else {
				wn, werr := s.spool.WriteAt(buf[:n], pos)
				if werr != nil || wn != n {
					result.Kind = resultLocal
					result.Message = fmt.Sprintf("spool write %d/%d: %v", wn, n, werr)
					result.Connection = h1
					return
				}
				// Keep the last read uncommitted until the response framing is
				// complete when at wireEnd or when Content-Length is absent.
				if pos+int64(n) == stop && stop == a.lease.Span.Hi && (wireEnd == stop || resp.ContentLength < 0) {
					bodyEnd = time.Now()
					rem := wireEnd - (pos + int64(n))
					for rem > 0 && rerr == nil {
						var m int
						m, rerr = read(rem)
						result.Drain += int64(m)
						rem -= int64(m)
						if m == 0 && rerr == nil {
							emptyReads++
							if emptyReads >= 100 {
								rerr = io.ErrNoProgress
							}
						} else {
							emptyReads = 0
						}
					}
					if rem == 0 && rerr == nil {
						var extra [1]byte
						var extraN int
						extraN, rerr = resp.Body.Read(extra[:])
						if extraN > 0 {
							result.Read += int64(extraN)
							s.upstreamReadBytes.Add(int64(extraN))
							result.Kind = resultIntegrity
							result.Message = "upstream sent bytes beyond declared range"
							result.Connection = h1
							return
						}
						if rerr == nil {
							rerr = io.ErrNoProgress
						}
					}
					if rem != 0 || rerr != io.EOF {
						prior := result.Read
						result = transportResult(a.ctx, rerr, conn.failed() || h1)
						result.Read = prior
						return
					}
					pos += int64(n)
					wirePos = wireEnd
					s.firstUpBodyNs.CompareAndSwap(0, bodyEnd.UnixNano())
					a.mark(bodyEnd, pos)
					signal(d.progressWake)
					return
				}
				pos += int64(n)
				wirePos = pos
				now := time.Now()
				s.firstUpBodyNs.CompareAndSwap(0, now.UnixNano())
				a.mark(now, pos)
				signal(d.progressWake)
			}
		}
		if rerr != nil {
			if wirePos >= wireEnd && pos >= min(stop, a.stop.Load()) && rerr == io.EOF {
				return
			}
			prior := result.Read
			result = transportResult(a.ctx, rerr, conn.failed() || h1)
			result.Read = prior
			return
		}
	}
}

func transportResult(ctx context.Context, err error, connection bool) attemptResult {
	kind := resultTransport
	if ctx.Err() != nil {
		kind = resultCanceled
	}
	return attemptResult{Kind: kind, Message: err.Error(), Connection: connection}
}

func classifyAttempt(err error, h1 bool) attemptResult {
	if errors.Is(err, errIntegrityMismatch) {
		return attemptResult{Kind: resultIntegrity, Message: err.Error(), Connection: h1}
	}
	var api *upstreamAPIError
	if errors.As(err, &api) {
		k := resultBusiness
		switch {
		case api.Status == 401:
			k = resultAuth
		case api.Status == 429 || api.Status == 403 && api.Retryable:
			k = resultRate
		case api.Status >= 500:
			k = resultServer
		case api.Status != 403 && api.Status != 404 && api.Status != 410:
			k = resultTransport
		}
		return attemptResult{Kind: k, Status: api.Status, Message: api.Error(), Reason: api.Reason, QuotaUntil: api.QuotaUntil, RetryAfter: api.RetryAfter, Connection: h1}
	}
	return attemptResult{Kind: resultTransport, Message: err.Error(), Connection: h1}
}
