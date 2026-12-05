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
	} `json:"data"`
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

func (b *Booster) getLinkHit(ctx context.Context, reqPath string, forceRefresh bool) (cachedLink, bool, error) {
	onHit := func(cl *cachedLink) {
		now := time.Now()
		cl.LastAccess = now
		if time.Until(cl.ExpiresAt) < 25*time.Minute && now.After(cl.RefreshAfter) {
			cl.RefreshAfter = now.Add(30 * time.Second)
			b.runBackground(func() {
				rctx, cancel := context.WithTimeout(b.ctx, 10*time.Second)
				defer cancel()
				_, _ = b.getLink(rctx, reqPath, true)
			})
		}
	}
	return b.linkCache.do(ctx, reqPath, forceRefresh, onHit, func() (cachedLink, error) {
		var lResp linkResp
		if err := b.callOpenList(b.ctx, "/api/fs/link", map[string]any{"path": reqPath}, &lResp); err != nil || lResp.Code != 200 || lResp.Data.URL == "" {
			return cachedLink{}, fmt.Errorf("openlist link failed: %v (%s)", err, lResp.Message)
		}
		if u, uerr := url.Parse(lResp.Data.URL); uerr != nil || u.Scheme != "https" || u.Host == "" {
			return cachedLink{}, fmt.Errorf("invalid upstream link URL")
		}
		access := time.Now()
		if forceRefresh {
			b.linkCache.mu.Lock()
			if prev, ok := b.linkCache.entries[reqPath]; ok {
				access = prev.LastAccess
			}
			b.linkCache.mu.Unlock()
		}
		return cachedLink{LastAccess: access, URL: lResp.Data.URL, Header: lResp.Data.Header, ExpiresAt: time.Now().Add(40 * time.Minute)}, nil
	})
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

func (b *Booster) refreshCredential(ctx context.Context, path string, old cachedLink) (cachedLink, error) {
	b.linkCache.mu.Lock()
	current := b.linkCache.entries[path]
	b.linkCache.mu.Unlock()
	if !sameLink(old, current) && current.URL != "" && time.Now().Before(current.ExpiresAt) {
		return current, nil
	}
	return b.getLink(ctx, path, true)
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
			if link.ExpiresAt.Sub(now) < 25*time.Minute && !now.Before(link.RefreshAfter) {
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
				_, _ = b.getLink(b.ctx, p, true)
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
	if prior := b.nextHeadPrefetch.Load(); prior > now.UnixNano() || !b.nextHeadPrefetch.CompareAndSwap(prior, now.Add(HeadPrefetchInterval).UnixNano()) {
		return
	}
	b.runBackground(func() {
		if _, err := b.getLink(b.ctx, reqPath, false); err == nil {
			b.prefetchDirSiblings(reqPath)
		}
	})
}

// Non-blocking directory-level sibling warm: lists the parent directory at most
// once per 10 minutes (using OpenList's cached listing), seeds sibling metadata
// without extra /api/fs/get calls, and pre-warms at most 2 adjacent sibling links.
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
		rctx, cancel := context.WithTimeout(b.ctx, 10*time.Second)
		defer cancel()
		var lResp listResp
		if err := b.callOpenList(rctx, "/api/fs/list", map[string]any{"path": dir, "page": 1, "per_page": 32, "refresh": false}, &lResp); err != nil || lResp.Code != 200 || len(lResp.Data.Content) == 0 {
			return
		}
		ts := time.Now()
		var siblings []string
		selfIdx := -1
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

		// Warm up to 2 adjacent uncached sibling links (preferring the next entries in order).
		var targets []string
		addTarget := func(p string) {
			if p == reqPath || len(targets) >= 2 {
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
			for i := selfIdx + 1; i < len(siblings) && len(targets) < 2; i++ {
				addTarget(siblings[i])
			}
			for i := selfIdx - 1; i >= 0 && len(targets) < 2; i-- {
				addTarget(siblings[i])
			}
		} else {
			for _, p := range siblings {
				addTarget(p)
			}
		}
		for _, p := range targets {
			if rctx.Err() != nil {
				return
			}
			_, _ = b.getLink(rctx, p, false)
		}
	})
}
