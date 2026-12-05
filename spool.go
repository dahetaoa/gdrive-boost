package main

import (
	"fmt"
	"io"
	"sync"
)

// Spool implementations share this block interface so the scheduler can
// conservatively reserve physical backing in whole blocks in every mode.
type spoolSegment interface {
	io.WriterAt
	Send(io.Writer, Span) (int64, bool, error)
	Close() error
}

type segmentedSpool struct {
	// The lock protects the segment directory only. Transfer I/O is outside
	// the lock. The lease and retire protocol ensures no use-after-close.
	mu       sync.Mutex
	segments map[int64]spoolSegment
	create   func() (spoolSegment, error)
}

func newSegmentedSpool(create func() (spoolSegment, error)) *segmentedSpool {
	return &segmentedSpool{segments: make(map[int64]spoolSegment), create: create}
}

func (s *segmentedSpool) segment(block int64, create bool) (spoolSegment, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	seg := s.segments[block]
	if seg == nil && create {
		var err error
		seg, err = s.create()
		if err != nil {
			return nil, err
		}
		s.segments[block] = seg
	}
	if seg == nil {
		return nil, fmt.Errorf("spool segment %d missing", block)
	}
	return seg, nil
}

func (s *segmentedSpool) WriteAt(p []byte, at int64) (int, error) {
	var written int
	for len(p) > 0 {
		block, off := at/spoolBlock, at%spoolBlock
		seg, err := s.segment(block, true)
		if err != nil {
			return written, err
		}
		count := min(len(p), int(spoolBlock-off))
		n, err := seg.WriteAt(p[:count], off)
		written += n
		if err != nil {
			return written, err
		}
		if n != count {
			return written, io.ErrShortWrite
		}
		p = p[n:]
		at += int64(n)
	}
	return written, nil
}

func (s *segmentedSpool) Send(w io.Writer, span Span) (int64, bool, error) {
	var sent int64
	allFile := true
	for span.Lo < span.Hi {
		block, off := span.Lo/spoolBlock, span.Lo%spoolBlock
		seg, err := s.segment(block, false)
		if err != nil {
			return sent, false, err
		}
		count := min(span.Len(), spoolBlock-off)
		n, file, err := seg.Send(w, Span{off, off + count})
		sent += n
		allFile = allFile && file
		if err != nil {
			return sent, allFile, err
		}
		if n != count {
			return sent, allFile, io.ErrShortWrite
		}
		span.Lo += n
	}
	return sent, allFile, nil
}

func (s *segmentedSpool) reclaimBlock(block int64) error {
	s.mu.Lock()
	seg := s.segments[block]
	delete(s.segments, block)
	s.mu.Unlock()
	if seg != nil {
		return seg.Close()
	}
	return nil
}

func (s *segmentedSpool) Reclaim(span Span) error {
	if err := alignedReclaim(span); err != nil {
		return err
	}
	for off := span.Lo; off < span.Hi; off += spoolBlock {
		if err := s.reclaimBlock(off / spoolBlock); err != nil {
			return err
		}
	}
	return nil
}

func (s *segmentedSpool) Close() error {
	var first error
	for _, seg := range s.segments {
		if err := seg.Close(); first == nil {
			first = err
		}
	}
	clear(s.segments)
	return first
}

func alignedReclaim(span Span) error {
	if span.Lo < 0 || span.Hi < span.Lo || span.Lo%spoolBlock != 0 || span.Hi%spoolBlock != 0 {
		return fmt.Errorf("unaligned spool reclaim: %+v", span)
	}
	return nil
}

type memorySegment []byte

func (s memorySegment) WriteAt(p []byte, off int64) (int, error) {
	n := copy(s[off:], p)
	if n != len(p) {
		return n, io.ErrShortWrite
	}
	return n, nil
}
func (s memorySegment) Send(w io.Writer, span Span) (int64, bool, error) {
	n, err := w.Write(s[span.Lo:span.Hi])
	if err == nil && int64(n) != span.Len() {
		err = io.ErrShortWrite
	}
	return int64(n), false, err
}
func (s memorySegment) Close() error { return nil }
func heapSpool() Spool {
	return newSegmentedSpool(func() (spoolSegment, error) { return make(memorySegment, spoolBlock), nil })
}

type spoolFactory struct {
	Mode string
	New  func(int64) (Spool, error)
}
