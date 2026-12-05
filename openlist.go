package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/url"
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
		etag, lastMod := "", ""
		for _, k := range []string{"sha256", "sha1", "md5"} {
			if h := strings.TrimSpace(gResp.Data.HashInfo[k]); h != "" {
				etag = fmt.Sprintf(`"%s"`, h)
				break
			}
		}
		if etag == "" && gResp.Data.Modified != "" {
			etag = fmt.Sprintf(`W/"%d-%s"`, gResp.Data.Size, gResp.Data.Modified)
		}
		if tm, err := time.Parse(time.RFC3339Nano, gResp.Data.Modified); err == nil {
			lastMod = tm.UTC().Format(http.TimeFormat)
		}
		now := time.Now()
		return cachedMeta{
			Size: gResp.Data.Size, Name: gResp.Data.Name, IsDir: gResp.Data.IsDir,
			ETag: etag, LastModified: lastMod, FreshUntil: now.Add(5 * time.Minute), ExpiresAt: now.Add(60 * time.Minute),
		}, nil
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
		if time.Until(cl.ExpiresAt) < 20*time.Minute && now.After(cl.RefreshAfter) {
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

// Refresh a recently accessed link ahead of expiry, even if no new GET has
// arrived yet. Refreshes retain the last real access, so idle files age out.
func (b *Booster) refreshRecentLinks(now time.Time) {
	b.linkCache.mu.Lock()
	var paths []string
	for path, link := range b.linkCache.entries {
		if now.Sub(link.LastAccess) < 30*time.Minute && link.ExpiresAt.Sub(now) < 20*time.Minute && !now.Before(link.RefreshAfter) {
			link.RefreshAfter = now.Add(30 * time.Second)
			b.linkCache.entries[path] = link
			paths = append(paths, path)
		}
	}
	b.linkCache.mu.Unlock()
	if len(paths) > 0 {
		b.runBackground(func() {
			for _, path := range paths {
				if b.ctx.Err() != nil {
					return
				}
				_, _ = b.getLink(b.ctx, path, true)
			}
		})
	}
}

func (b *Booster) prefetchHeadLink(path string) {
	now := time.Now()
	if prior := b.nextHeadPrefetch.Load(); prior > now.UnixNano() || !b.nextHeadPrefetch.CompareAndSwap(prior, now.Add(HeadPrefetchInterval).UnixNano()) {
		return
	}
	b.runBackground(func() { _, _ = b.getLink(b.ctx, path, false) })
}
