package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"path"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type linkResp struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    struct {
		URL    string              `json:"url"`
		Header map[string][]string `json:"header"`
	} `json:"data"`
}

type getResp struct {
	CodeAlt int    `json:"code"`
	Message string `json:"message"`
	Data    struct {
		Name, Modified string
		Size           int64             `json:"size"`
		IsDir          bool              `json:"is_dir"`
		HashInfo       map[string]string `json:"hash_info"`
	} `json:"data"`
}

type listItem struct {
	Name     string            `json:"name"`
	Size     int64             `json:"size"`
	IsDir    bool              `json:"is_dir"`
	Modified string            `json:"modified"`
	HashInfo map[string]string `json:"hash_info"`
}

type listResp struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    struct {
		Content []listItem `json:"content"`
		Total   int        `json:"total"`
	} `json:"data"`
}

type mountTokenKey struct {
	mount string
	host  string
}

type mountTokenState struct {
	token      string
	prevToken  string
	authHeader []string
	seenAt     time.Time
	knownFresh bool
	expiresAt  time.Time
}

func mountPrefix(reqPath string) string {
	clean := path.Clean("/" + strings.TrimSpace(reqPath))
	if clean == "/" {
		return "/"
	}
	trimmed := strings.TrimPrefix(clean, "/")
	if idx := strings.IndexByte(trimmed, '/'); idx >= 0 {
		return "/" + trimmed[:idx]
	}
	return "/"
}

func linkHost(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil {
		return ""
	}
	return strings.ToLower(u.Host)
}

func extractBearerToken(h map[string][]string) (string, string) {
	for k, vals := range h {
		if !strings.EqualFold(k, "Authorization") {
			continue
		}
		for _, v := range vals {
			v = strings.TrimSpace(v)
			if len(v) > 7 && strings.EqualFold(v[:7], "Bearer ") {
				if tok := strings.TrimSpace(v[7:]); tok != "" {
					return k, tok
				}
			}
		}
	}
	return "", ""
}

func cloneHeaderMap(h map[string][]string) map[string][]string {
	if len(h) == 0 {
		return make(map[string][]string)
	}
	cp := make(map[string][]string, len(h))
	for k, vals := range h {
		cp[k] = slices.Clone(vals)
	}
	return cp
}

func setAuthHeader(h map[string][]string, vals []string) {
	for k := range h {
		if strings.EqualFold(k, "Authorization") {
			delete(h, k)
		}
	}
	h["Authorization"] = slices.Clone(vals)
}

func earlierTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

type cachedLink struct {
	LastAccess   time.Time
	URL          string
	Header       map[string][]string
	ExpiresAt    time.Time
	RefreshAfter time.Time
}

type cachedMeta struct {
	Size                     int64
	Name, ETag, LastModified string
	IsDir                    bool
	FreshUntil, RefreshAfter time.Time
	ExpiresAt                time.Time
}

type inflightCall[T any] struct {
	done chan struct{}
	val  T
	err  error
}

type sfCache[T any] struct {
	mu          sync.Mutex
	entries     map[string]T
	inflight    map[string]*inflightCall[T]
	invalidated map[*inflightCall[T]]bool
	expOf       func(T) time.Time
}

func newSFCache[T any](expFn func(T) time.Time) sfCache[T] {
	return sfCache[T]{entries: make(map[string]T), inflight: make(map[string]*inflightCall[T]), expOf: expFn}
}

func (c *sfCache[T]) do(ctx context.Context, key string, bypass bool, onHit func(*T), fetch func() (T, error)) (T, bool, error) {
	now := time.Now()
	c.mu.Lock()
	if !bypass {
		if v, ok := c.entries[key]; ok && now.Before(c.expOf(v)) {
			if onHit != nil {
				onHit(&v)
				c.entries[key] = v
			}
			c.mu.Unlock()
			return v, true, nil
		}
	}
	if call, ok := c.inflight[key]; ok {
		c.mu.Unlock()
		select {
		case <-call.done:
			return call.val, false, call.err
		case <-ctx.Done():
			var zero T
			return zero, false, ctx.Err()
		}
	}
	call := &inflightCall[T]{done: make(chan struct{})}
	c.inflight[key] = call
	c.mu.Unlock()

	val, err := fetch()
	c.mu.Lock()
	if err == nil && !c.invalidated[call] {
		if len(c.entries) > 512 {
			now2 := time.Now()
			for k, old := range c.entries {
				if now2.After(c.expOf(old)) {
					delete(c.entries, k)
				}
			}
		}
		c.entries[key] = val
	}
	call.val, call.err = val, err
	if c.inflight[key] == call {
		delete(c.inflight, key)
	}
	delete(c.invalidated, call)
	close(call.done)
	c.mu.Unlock()
	return val, false, err
}

func (b *Booster) callOpenList(ctx context.Context, ep string, bodyObj, out any) error {
	raw, _ := json.Marshal(bodyObj)
	req, err := http.NewRequestWithContext(ctx, "POST", b.cfg.OpenListAPI+ep, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", b.cfg.OpenListTok)
	resp, err := b.apiClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("openlist %s status=%d", ep, resp.StatusCode)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func metaFromFields(name string, size int64, isDir bool, modified string, hashInfo map[string]string, now time.Time) cachedMeta {
	etag, lastMod := "", ""
	for _, k := range []string{"sha256", "sha1", "md5"} {
		if h := strings.TrimSpace(hashInfo[k]); h != "" {
			etag = fmt.Sprintf(`"%s"`, h)
			break
		}
	}
	if etag == "" && modified != "" {
		etag = fmt.Sprintf(`W/"%d-%s"`, size, modified)
	}
	if tm, err := time.Parse(time.RFC3339Nano, modified); err == nil {
		lastMod = tm.UTC().Format(http.TimeFormat)
	}
	return cachedMeta{
		Size: size, Name: name, IsDir: isDir,
		ETag: etag, LastModified: lastMod, FreshUntil: now.Add(3 * time.Minute), ExpiresAt: now.Add(60 * time.Minute),
	}
}

func (b *Booster) getMeta(ctx context.Context, reqPath string) (cachedMeta, error) {
	cm, _, err := b.getMetaOptHit(ctx, reqPath, false)
	return cm, err
}

func (b *Booster) getMetaOptHit(ctx context.Context, reqPath string, forceRefresh bool) (cachedMeta, bool, error) {
	onHit := func(cm *cachedMeta) {
		now := time.Now()
		if now.After(cm.FreshUntil) && now.After(cm.RefreshAfter) {
			cm.RefreshAfter = now.Add(30 * time.Second)
			b.runBackground(func() {
				rctx, cancel := context.WithTimeout(b.ctx, 10*time.Second)
				defer cancel()
				_, _, _ = b.getMetaOptHit(rctx, reqPath, true)
			})
		}
	}
	return b.metaCache.do(ctx, reqPath, forceRefresh, onHit, func() (cachedMeta, error) {
		var gResp getResp
		if err := b.callOpenList(b.ctx, "/api/fs/get", map[string]any{"path": reqPath}, &gResp); err != nil || gResp.CodeAlt != 200 {
			return cachedMeta{}, fmt.Errorf("openlist get failed: %v (%s)", err, gResp.Message)
		}
		return metaFromFields(gResp.Data.Name, gResp.Data.Size, gResp.Data.IsDir, gResp.Data.Modified, gResp.Data.HashInfo, time.Now()), nil
	})
}

func (b *Booster) getLink(ctx context.Context, reqPath string, forceRefresh bool) (cachedLink, error) {
	cl, _, err := b.getLinkHit(ctx, reqPath, forceRefresh)
	return cl, err
}

func (b *Booster) recordMountToken(reqPath, rawURL string, hdr map[string][]string, now time.Time) (expiresAt time.Time, rotated bool, syncAuth []string, mount, host string) {
	b.mountTokenMu.Lock()
	defer b.mountTokenMu.Unlock()
	b.lastOpenListLink = now

	authKey, tok := extractBearerToken(hdr)
	if tok == "" {
		return now.Add(DefaultLinkTTL), false, nil, "", ""
	}
	mount = mountPrefix(reqPath)
	host = linkHost(rawURL)
	if host == "" {
		return now.Add(DefaultLinkTTL), false, nil, "", ""
	}
	if b.mountTokens == nil {
		b.mountTokens = make(map[mountTokenKey]*mountTokenState)
	}
	key := mountTokenKey{mount: mount, host: host}
	st := b.mountTokens[key]
	if st == nil {
		// First observation of a Bearer token on this mount: remaining lifetime in OpenList
		// is unknown, so cap conservatively at BearerUnknownAgeTTL to probe rotation early.
		exp := now.Add(BearerUnknownAgeTTL)
		authVals := slices.Clone(hdr[authKey])
		b.mountTokens[key] = &mountTokenState{
			token:      tok,
			authHeader: authVals,
			seenAt:     now,
			knownFresh: false,
			expiresAt:  exp,
		}
		return exp, false, nil, mount, host
	}
	if tok == st.token {
		// Token unchanged: never blindly extend by 40m; bound by seenAt + BearerFreshTTL.
		maxExp := st.seenAt.Add(BearerFreshTTL)
		exp := st.expiresAt
		if st.knownFresh {
			exp = maxExp
		}
		if !now.Before(exp) {
			if now.Before(maxExp) {
				exp = earlierTime(now.Add(5*time.Minute), maxExp)
			} else {
				exp = now.Add(time.Minute)
			}
			st.expiresAt = exp
		}
		return exp, false, nil, mount, host
	}
	if tok == st.prevToken && now.Sub(st.seenAt) < 2*time.Minute && now.Before(st.expiresAt) {
		// Out-of-order response carrying the just-retired token: upgrade to the newer token.
		setAuthHeader(hdr, st.authHeader)
		return st.expiresAt, false, nil, mount, host
	}
	// Bearer token rotated: OpenList refreshed Google OAuth credentials for this mount.
	exp := now.Add(BearerFreshTTL)
	authVals := slices.Clone(hdr[authKey])
	st.prevToken = st.token
	st.token = tok
	st.authHeader = authVals
	st.seenAt = now
	st.knownFresh = true
	st.expiresAt = exp
	return exp, true, authVals, mount, host
}

func (b *Booster) syncMountLinks(originPath, mount, host string, authVals []string, expiresAt time.Time) {
	if len(authVals) == 0 || host == "" {
		return
	}
	b.linkCache.mu.Lock()
	defer b.linkCache.mu.Unlock()
	for p, entry := range b.linkCache.entries {
		if p == originPath || mountPrefix(p) != mount || linkHost(entry.URL) != host {
			continue
		}
		if _, existingTok := extractBearerToken(entry.Header); existingTok == "" {
			continue
		}
		cloned := cloneHeaderMap(entry.Header)
		setAuthHeader(cloned, authVals)
		entry.Header = cloned
		entry.ExpiresAt = expiresAt
		entry.RefreshAfter = time.Time{}
		b.linkCache.entries[p] = entry
	}
}

func (b *Booster) recordLastLinkPath(reqPath string, onlyIfEmpty bool) {
	if reqPath == "" {
		return
	}
	b.mountTokenMu.Lock()
	if !onlyIfEmpty || b.lastKnownLinkPath == "" {
		b.lastKnownLinkPath = reqPath
	}
	b.mountTokenMu.Unlock()
}

func (b *Booster) hasNewerLink(reqPath string, current cachedLink) bool {
	now := time.Now()
	b.linkCache.mu.Lock()
	cached, ok := b.linkCache.entries[reqPath]
	b.linkCache.mu.Unlock()
	if ok && cached.URL != "" && now.Before(cached.ExpiresAt) && !sameLink(current, cached) {
		return true
	}
	if _, tok := extractBearerToken(current.Header); tok != "" {
		key := mountTokenKey{mount: mountPrefix(reqPath), host: linkHost(current.URL)}
		b.mountTokenMu.Lock()
		st := b.mountTokens[key]
		newer := st != nil && st.token != "" && st.token != tok && now.Before(st.expiresAt)
		b.mountTokenMu.Unlock()
		return newer
	}
	return false
}

// Keep OpenList's outbound HTTP/2 connection to Google Drive warm by silently
// pinging the most recently accessed path every OpenListKeepaliveInterval (90s).
// Also discovers mount-level OAuth Bearer token rotations proactively.
func (b *Booster) keepaliveOpenList(now time.Time) {
	b.mountTokenMu.Lock()
	target := b.lastKnownLinkPath
	lastCall := b.lastOpenListLink
	b.mountTokenMu.Unlock()

	if target == "" {
		var latest time.Time
		b.linkCache.mu.Lock()
		for p, cl := range b.linkCache.entries {
			if target == "" || cl.LastAccess.After(latest) {
				target = p
				latest = cl.LastAccess
			}
		}
		b.linkCache.mu.Unlock()
		if target == "" {
			return
		}
	}
	if !lastCall.IsZero() && now.Sub(lastCall) < OpenListKeepaliveInterval {
		return
	}
	b.mountTokenMu.Lock()
	if !b.lastOpenListLink.IsZero() && now.Sub(b.lastOpenListLink) < OpenListKeepaliveInterval {
		b.mountTokenMu.Unlock()
		return
	}
	b.lastOpenListLink = now
	if b.lastKnownLinkPath == "" {
		b.lastKnownLinkPath = target
	}
	b.mountTokenMu.Unlock()

	b.runBackground(func() {
		rctx, cancel := context.WithTimeout(b.ctx, 15*time.Second)
		defer cancel()
		_, _ = b.getLink(rctx, target, true)
	})
}

func linkRefreshLead(cl cachedLink) time.Duration {
	if _, tok := extractBearerToken(cl.Header); tok != "" {
		return ProactiveRefreshLead
	}
	return 25 * time.Minute
}

func (b *Booster) getLinkHit(ctx context.Context, reqPath string, forceRefresh bool) (cachedLink, bool, error) {
	onHit := func(cl *cachedLink) {
		now := time.Now()
		cl.LastAccess = now
		if time.Until(cl.ExpiresAt) < linkRefreshLead(*cl) && now.After(cl.RefreshAfter) {
			cl.RefreshAfter = now.Add(30 * time.Second)
			b.runBackground(func() {
				rctx, cancel := context.WithTimeout(b.ctx, 15*time.Second)
				defer cancel()
				_, _ = b.getLink(rctx, reqPath, true)
			})
		}
	}
	var tokenRotated atomic.Bool
	cl, hit, err := b.linkCache.do(ctx, reqPath, forceRefresh, onHit, func() (cachedLink, error) {
		fctx, cancel := context.WithTimeout(b.ctx, 15*time.Second)
		defer cancel()
		var lResp linkResp
		if err := b.callOpenList(fctx, "/api/fs/link", map[string]any{"path": reqPath}, &lResp); err != nil || lResp.Code != 200 || lResp.Data.URL == "" {
			return cachedLink{}, fmt.Errorf("openlist link failed: %v (%s)", err, lResp.Message)
		}
		if u, uerr := url.Parse(lResp.Data.URL); uerr != nil || u.Scheme != "https" || u.Host == "" {
			return cachedLink{}, fmt.Errorf("invalid upstream link URL")
		}
		now := time.Now()
		hdr := cloneHeaderMap(lResp.Data.Header)
		expiresAt, rotated, syncAuth, mount, host := b.recordMountToken(reqPath, lResp.Data.URL, hdr, now)
		if rotated {
			b.syncMountLinks(reqPath, mount, host, syncAuth, expiresAt)
			tokenRotated.Store(true)
		}
		access := now
		if forceRefresh {
			b.linkCache.mu.Lock()
			if prev, ok := b.linkCache.entries[reqPath]; ok {
				access = prev.LastAccess
			}
			b.linkCache.mu.Unlock()
		}
		return cachedLink{LastAccess: access, URL: lResp.Data.URL, Header: hdr, ExpiresAt: expiresAt}, nil
	})
	if err == nil {
		if tokenRotated.Load() {
			b.tokenEpoch.Add(1)
		}
		b.recordLastLinkPath(reqPath, forceRefresh)
	}
	return cl, hit, err
}

type metaLinkTiming struct {
	MetaMs  float64
	MetaHit bool
	LinkMs  float64
	LinkHit bool
}

func (b *Booster) getMetaAndLinkTracked(ctx context.Context, reqPath string, refresh bool) (cachedMeta, cachedLink, metaLinkTiming, error) {
	var wg sync.WaitGroup
	var cm cachedMeta
	var cl cachedLink
	var errM, errL error
	var tm metaLinkTiming
	wg.Add(2)
	go func() {
		defer wg.Done()
		t0 := time.Now()
		cm, tm.MetaHit, errM = b.getMetaOptHit(ctx, reqPath, refresh)
		tm.MetaMs = float64(time.Since(t0).Microseconds()) / 1000.0
	}()
	go func() {
		defer wg.Done()
		t0 := time.Now()
		cl, tm.LinkHit, errL = b.getLinkHit(ctx, reqPath, refresh)
		tm.LinkMs = float64(time.Since(t0).Microseconds()) / 1000.0
	}()
	wg.Wait()
	if errM != nil {
		return cachedMeta{}, cachedLink{}, tm, errM
	}
	return cm, cl, tm, errL
}

func sameLink(a, b cachedLink) bool {
	return a.URL == b.URL && maps.EqualFunc(a.Header, b.Header, slices.Equal[[]string])
}

func (b *Booster) refreshCredential(ctx context.Context, reqPath string, old cachedLink) (cachedLink, error) {
	now := time.Now()
	b.linkCache.mu.Lock()
	current := b.linkCache.entries[reqPath]
	b.linkCache.mu.Unlock()
	if !sameLink(old, current) && current.URL != "" && now.Before(current.ExpiresAt) {
		return current, nil
	}
	// If another file on the same mount already rotated the Bearer token while this
	// entry was absent from linkCache, apply it locally without another OpenList call.
	if _, oldTok := extractBearerToken(old.Header); oldTok != "" && old.URL != "" {
		key := mountTokenKey{mount: mountPrefix(reqPath), host: linkHost(old.URL)}
		b.mountTokenMu.Lock()
		st := b.mountTokens[key]
		var authVals []string
		var exp time.Time
		if st != nil && st.token != "" && st.token != oldTok && now.Before(st.expiresAt) {
			authVals = slices.Clone(st.authHeader)
			exp = st.expiresAt
		}
		b.mountTokenMu.Unlock()
		if len(authVals) > 0 {
			updated := old
			updated.Header = cloneHeaderMap(old.Header)
			setAuthHeader(updated.Header, authVals)
			updated.ExpiresAt = exp
			updated.RefreshAfter = time.Time{}
			b.linkCache.mu.Lock()
			b.linkCache.entries[reqPath] = updated
			b.linkCache.mu.Unlock()
			return updated, nil
		}
	}
	return b.getLink(ctx, reqPath, true)
}

// Drop stale cached metadata and detach an in-flight refresh so a future
// request can load a fresh generation. The old caller still receives its reply.
func (c *sfCache[T]) invalidate(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.entries, key)
	if call := c.inflight[key]; call != nil {
		if c.invalidated == nil {
			c.invalidated = make(map[*inflightCall[T]]bool)
		}
		c.invalidated[call] = true
		delete(c.inflight, key)
	}
}

// Refresh recently accessed links and metadata ahead of expiry, even if no new
// GET has arrived yet. Refreshes retain the last real access, so idle files age out.
func (b *Booster) refreshRecentLinks(now time.Time) {
	b.linkCache.mu.Lock()
	var linkPaths, activePaths []string
	for p, link := range b.linkCache.entries {
		if now.Sub(link.LastAccess) < 40*time.Minute {
			activePaths = append(activePaths, p)
			if link.ExpiresAt.Sub(now) < linkRefreshLead(link) && !now.Before(link.RefreshAfter) {
				link.RefreshAfter = now.Add(30 * time.Second)
				b.linkCache.entries[p] = link
				linkPaths = append(linkPaths, p)
			}
		}
	}
	b.linkCache.mu.Unlock()

	var metaPaths []string
	if len(activePaths) > 0 {
		b.metaCache.mu.Lock()
		for _, p := range activePaths {
			if cm, ok := b.metaCache.entries[p]; ok && now.After(cm.FreshUntil) && !now.Before(cm.RefreshAfter) {
				cm.RefreshAfter = now.Add(30 * time.Second)
				b.metaCache.entries[p] = cm
				metaPaths = append(metaPaths, p)
			}
		}
		b.metaCache.mu.Unlock()
	}

	if len(linkPaths) > 0 || len(metaPaths) > 0 {
		b.runBackground(func() {
			for _, p := range linkPaths {
				if b.ctx.Err() != nil {
					return
				}
				rctx, cancel := context.WithTimeout(b.ctx, 15*time.Second)
				_, _ = b.getLink(rctx, p, true)
				cancel()
			}
			for _, p := range metaPaths {
				if b.ctx.Err() != nil {
					return
				}
				_, _, _ = b.getMetaOptHit(b.ctx, p, true)
			}
		})
	}
}

func (b *Booster) prefetchHeadLink(reqPath string) {
	now := time.Now()
	b.headPrefetchMu.Lock()
	if b.headPrefetched == nil {
		b.headPrefetched = make(map[string]time.Time)
	}
	if last, ok := b.headPrefetched[reqPath]; ok && now.Sub(last) < HeadPrefetchDedup {
		b.headPrefetchMu.Unlock()
		return
	}
	if len(b.headPrefetched) > 256 {
		for k, t := range b.headPrefetched {
			if now.Sub(t) >= HeadPrefetchDedup {
				delete(b.headPrefetched, k)
			}
		}
	}
	b.headPrefetched[reqPath] = now
	b.headPrefetchMu.Unlock()

	b.runBackground(func() {
		rctx, cancel := context.WithTimeout(b.ctx, 15*time.Second)
		defer cancel()
		if _, err := b.getLink(rctx, reqPath, false); err == nil {
			b.prefetchDirSiblings(reqPath)
		}
	})
}

const (
	dirPrefetchPerPage     = 100
	dirPrefetchMaxPages    = 5
	dirPrefetchMaxSiblings = 4
	dirPrefetchPace        = 100 * time.Millisecond
)

// Non-blocking directory-level sibling warm: lists the parent directory at most
// once per 10 minutes (using OpenList's cached listing), seeds sibling metadata
// without extra /api/fs/get calls, and gently pre-warms up to 4 adjacent sibling links.
func (b *Booster) prefetchDirSiblings(reqPath string) {
	dir := path.Dir(reqPath)
	if dir == "" || dir == "." {
		return
	}
	now := time.Now()
	b.dirPrefetchMu.Lock()
	if b.dirPrefetched == nil {
		b.dirPrefetched = make(map[string]time.Time)
	}
	if last, ok := b.dirPrefetched[dir]; ok && now.Sub(last) < 10*time.Minute {
		b.dirPrefetchMu.Unlock()
		return
	}
	if len(b.dirPrefetched) > 256 {
		for k, t := range b.dirPrefetched {
			if now.Sub(t) >= 10*time.Minute {
				delete(b.dirPrefetched, k)
			}
		}
	}
	b.dirPrefetched[dir] = now
	b.dirPrefetchMu.Unlock()

	b.runBackground(func() {
		rctx, cancel := context.WithTimeout(b.ctx, 15*time.Second)
		defer cancel()
		var siblings []string
		selfIdx := -1
		fetchedItems := 0
		ts := time.Now()
		for page := 1; page <= dirPrefetchMaxPages; page++ {
			var lResp listResp
			if err := b.callOpenList(rctx, "/api/fs/list", map[string]any{"path": dir, "page": page, "per_page": dirPrefetchPerPage, "refresh": false}, &lResp); err != nil || lResp.Code != 200 || len(lResp.Data.Content) == 0 {
				break
			}
			fetchedItems += len(lResp.Data.Content)
			b.metaCache.mu.Lock()
			for _, item := range lResp.Data.Content {
				if item.IsDir || item.Name == "" || item.Size <= 0 {
					continue
				}
				full := path.Join(dir, item.Name)
				if full == reqPath {
					selfIdx = len(siblings)
				}
				siblings = append(siblings, full)
				if prev, ok := b.metaCache.entries[full]; !ok || ts.After(prev.FreshUntil) {
					if len(b.metaCache.entries) <= 512 {
						b.metaCache.entries[full] = metaFromFields(item.Name, item.Size, false, item.Modified, item.HashInfo, ts)
					}
				}
			}
			b.metaCache.mu.Unlock()
			if selfIdx >= 0 || len(lResp.Data.Content) < dirPrefetchPerPage || lResp.Data.Total <= fetchedItems {
				break
			}
		}
		if len(siblings) == 0 {
			return
		}

		// Warm up to 4 adjacent uncached sibling links (preferring the next entries in order).
		var targets []string
		addTarget := func(p string) {
			if p == reqPath || len(targets) >= dirPrefetchMaxSiblings {
				return
			}
			b.linkCache.mu.Lock()
			v, ok := b.linkCache.entries[p]
			fresh := ok && time.Now().Before(v.ExpiresAt)
			b.linkCache.mu.Unlock()
			if !fresh {
				targets = append(targets, p)
			}
		}
		if selfIdx >= 0 {
			for i := selfIdx + 1; i < len(siblings) && len(targets) < dirPrefetchMaxSiblings; i++ {
				addTarget(siblings[i])
			}
			for i := selfIdx - 1; i >= 0 && len(targets) < dirPrefetchMaxSiblings; i-- {
				addTarget(siblings[i])
			}
		} else {
			for _, p := range siblings {
				addTarget(p)
			}
		}
		for i, p := range targets {
			if i > 0 {
				timer := time.NewTimer(dirPrefetchPace)
				select {
				case <-rctx.Done():
					timer.Stop()
					return
				case <-timer.C:
				}
			}
			if rctx.Err() != nil {
				return
			}
			_, _ = b.getLink(rctx, p, false)
		}
	})
}
