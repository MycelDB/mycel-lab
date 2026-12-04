package processowner

import (
	"io"
	"os"
	"sync"
	"time"
)

const streamLimit = 64 << 10

// StreamCapture is private runtime data. Callers must sanitize any export of
// Bytes separately; marshaling the structure never exports raw bytes.
type StreamCapture struct {
	Bytes          []byte `json:"-"`
	DiscardedBytes uint64 `json:"discardedBytes"`
	Incomplete     bool   `json:"incomplete"`
}

type stream struct {
	reader *os.File
	done   chan struct{}
	mu     sync.Mutex
	data   StreamCapture
}

func newStream() (*stream, *os.File, error) {
	r, w, err := os.Pipe()
	if err != nil {
		return nil, nil, err
	}
	return &stream{reader: r, done: make(chan struct{})}, w, nil
}

func (s *stream) drain() {
	defer close(s.done)
	defer s.reader.Close()
	if _, err := io.Copy(s, s.reader); err != nil {
		s.markIncomplete()
	}
}

func (s *stream) Write(raw []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := len(raw)
	if n >= streamLimit {
		s.data.DiscardedBytes += uint64(len(s.data.Bytes) + n - streamLimit)
		s.data.Bytes = append(s.data.Bytes[:0], raw[n-streamLimit:]...)
		return n, nil
	}
	if excess := len(s.data.Bytes) + n - streamLimit; excess > 0 {
		s.data.DiscardedBytes += uint64(excess)
		remaining := copy(s.data.Bytes, s.data.Bytes[excess:])
		s.data.Bytes = s.data.Bytes[:remaining]
	}
	s.data.Bytes = append(s.data.Bytes, raw...)
	return n, nil
}

func (s *stream) markIncomplete() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data.Incomplete = true
}

func (s *stream) capture() StreamCapture {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := s.data
	out.Bytes = append([]byte(nil), s.data.Bytes...)
	return out
}

func (c *Child) Logs() (stdout, stderr StreamCapture) {
	return c.streams[0].capture(), c.streams[1].capture()
}

func (c *Child) finishStreams() {
	timer := time.NewTimer(drainLimit)
	defer timer.Stop()
	for _, s := range c.streams {
		select {
		case <-s.done:
		case <-timer.C:
			// A writer outside the direct child may still hold a pipe.
			// Close only our own read handles; never signal a descendant.
			for _, remaining := range c.streams {
				select {
				case <-remaining.done:
				default:
					remaining.markIncomplete()
					_ = remaining.reader.Close()
				}
			}
			for _, remaining := range c.streams {
				<-remaining.done // closing os.Pipe's reader interrupts its blocked read
			}
			return
		}
	}
}
