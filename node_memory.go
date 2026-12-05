package main

import (
	"cmp"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"time"
)

// TCP body observations survive restarts for one working day. QUIC warmth
// belongs to a specific connection and must never be restored from disk.
const nodeMemoryAge = 12 * time.Hour

type nodeMemo struct {
	Track TrackKind `json:"track"`
	IP    string    `json:"ip"`
	Rate  float64   `json:"body_bytes_s"` // observed, slow and cut-short bodies included
	At    time.Time `json:"at"`
}

type nodeMemoryFile struct {
	Saved time.Time  `json:"saved"`
	Nodes []nodeMemo `json:"nodes"`
}

// memory is what this process knows now: per node, the mean of what its
// connections have been observed to carry; for nodes not observed here, the
// hint they came with (and its original date).
func (st *schedState) memory() []nodeMemo {
	type acc struct {
		sum float64
		n   int
		at  time.Time
	}
	seen := make(map[*nodeScore]*acc)
	for _, l := range st.lanes {
		if l.retired || l.Track != TrackTCPv4 {
			continue // a QUIC connection's worth is its sprint figure, which dies with the connection
		}
		a := seen[l.node]
		if a == nil {
			a = &acc{}
			seen[l.node] = a
		}
		if l.rate > 0 && !l.lastBody.IsZero() {
			a.sum += l.rate
			a.n++
			a.at = maxTime(a.at, l.lastBody)
		}
	}
	var out []nodeMemo
	for k, n := range st.nodes {
		if k.Track != TrackTCPv4 {
			continue
		}
		a := seen[n]
		switch {
		case a != nil && a.n > 0:
			out = append(out, nodeMemo{Track: k.Track, IP: k.IP, Rate: a.sum / float64(a.n), At: a.at})
		case n.speed > 0 && !n.last.IsZero():
			out = append(out, nodeMemo{Track: k.Track, IP: k.IP, Rate: n.speed, At: n.last})
		case n.hint > 0 && (st.now.IsZero() || st.now.Sub(n.hintAt) < nodeMemoryAge):
			out = append(out, nodeMemo{Track: k.Track, IP: k.IP, Rate: n.hint, At: n.hintAt})
		}
	}
	slices.SortFunc(out, func(a, b nodeMemo) int { return cmp.Compare(a.IP, b.IP) })
	return out
}

func loadNodeMemory(file string, now time.Time) map[nodeKey]nodeMemo {
	out := make(map[nodeKey]nodeMemo)
	if file == "" {
		return out
	}
	raw, err := os.ReadFile(file)
	if err != nil {
		return out
	}
	var f nodeMemoryFile
	if json.Unmarshal(raw, &f) != nil {
		return out
	}
	for _, m := range f.Nodes {
		if m.Rate > 0 && m.IP != "" && m.Track == TrackTCPv4 && now.Sub(m.At) < nodeMemoryAge && !m.At.After(now.Add(time.Minute)) {
			out[nodeKey{m.Track, m.IP}] = m
		}
	}
	return out
}

func saveNodeMemory(file string, nodes []nodeMemo, now time.Time) error {
	if file == "" {
		return nil
	}
	merged := loadNodeMemory(file, now)
	for _, m := range nodes {
		if m.Rate > 0 && m.IP != "" && m.Track == TrackTCPv4 && now.Sub(m.At) < nodeMemoryAge && !m.At.After(now.Add(time.Minute)) {
			merged[nodeKey{m.Track, m.IP}] = m
		}
	}
	if len(merged) == 0 {
		return nil
	}
	all := make([]nodeMemo, 0, len(merged))
	for _, m := range merged {
		all = append(all, m)
	}
	slices.SortFunc(all, func(a, b nodeMemo) int { return cmp.Compare(a.IP, b.IP) })
	raw, err := json.MarshalIndent(nodeMemoryFile{Saved: now, Nodes: all}, "", " ")
	if err != nil {
		return err
	}
	dir := filepath.Dir(file)
	if err := os.MkdirAll(dir, 0750); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".node-memory-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	_, err = tmp.Write(raw)
	cerr := tmp.Close()
	if err != nil {
		return err
	}
	if cerr != nil {
		return cerr
	}
	return os.Rename(tmp.Name(), file)
}
