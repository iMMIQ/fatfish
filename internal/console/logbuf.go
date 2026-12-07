package console

import (
	"bytes"
	"io"
	"log/slog"
	"sync"
)

// LogBroadcaster is an slog.Handler that tees JSON log lines to a bounded ring buffer and SSE subscribers.
type LogBroadcaster struct {
	slog.Handler
	mu      sync.RWMutex
	ring    []string
	maxSize int
	subs    map[chan string]struct{}
}

func NewLogBroadcaster(out io.Writer, level slog.Level, maxSize int) *LogBroadcaster {
	if maxSize <= 0 {
		maxSize = 200
	}
	lb := &LogBroadcaster{
		maxSize: maxSize,
		subs:    make(map[chan string]struct{}),
	}
	w := io.Writer(lb)
	if out != nil && out != io.Discard {
		w = io.MultiWriter(out, lb)
	}
	lb.Handler = slog.NewJSONHandler(w, &slog.HandlerOptions{Level: level})
	return lb
}

func (l *LogBroadcaster) Write(p []byte) (int, error) {
	line := string(bytes.TrimRight(p, "\r\n"))
	if line == "" {
		return len(p), nil
	}
	l.mu.Lock()
	l.ring = append(l.ring, line)
	if len(l.ring) > l.maxSize {
		l.ring = l.ring[len(l.ring)-l.maxSize:]
	}
	for ch := range l.subs {
		select {
		case ch <- line:
		default:
		}
	}
	l.mu.Unlock()
	return len(p), nil
}

func (l *LogBroadcaster) Recent() []string {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return append([]string(nil), l.ring...)
}

func (l *LogBroadcaster) Subscribe() (chan string, func()) {
	ch := make(chan string, 64)
	l.mu.Lock()
	l.subs[ch] = struct{}{}
	l.mu.Unlock()
	return ch, func() {
		l.mu.Lock()
		delete(l.subs, ch)
		l.mu.Unlock()
	}
}
