package console

import (
	"bytes"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
)

// LogBroadcaster is an slog.Handler that tees JSON log lines to a fixed-size circular ring buffer and SSE subscribers.
type LogBroadcaster struct {
	slog.Handler
	mu       sync.RWMutex
	ring     []string
	maxSize  int
	head     int // index of oldest entry when full; next write is (head+count)%maxSize
	count    int
	subs     map[chan string]struct{}
	subCount atomic.Int32
}

func NewLogBroadcaster(out io.Writer, level slog.Level, maxSize int) *LogBroadcaster {
	if maxSize <= 0 {
		maxSize = 200
	}
	lb := &LogBroadcaster{
		ring:    make([]string, maxSize),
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
	line := string(bytes.ReplaceAll(bytes.TrimRight(p, "\r\n"), []byte("\n"), []byte(" ")))
	if line == "" {
		return len(p), nil
	}
	l.mu.Lock()
	if l.count < l.maxSize {
		l.ring[(l.head+l.count)%l.maxSize] = line
		l.count++
	} else {
		l.ring[l.head] = line
		l.head = (l.head + 1) % l.maxSize
	}
	if l.subCount.Load() > 0 {
		for ch := range l.subs {
			select {
			case ch <- line:
			default:
			}
		}
	}
	l.mu.Unlock()
	return len(p), nil
}

func (l *LogBroadcaster) Recent() []string {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.count == 0 {
		return nil
	}
	out := make([]string, l.count)
	if l.head+l.count <= l.maxSize {
		copy(out, l.ring[l.head:l.head+l.count])
	} else {
		n := copy(out, l.ring[l.head:])
		copy(out[n:], l.ring[:l.count-n])
	}
	return out
}

const maxLogSubscribers = 32

func (l *LogBroadcaster) Subscribe() (chan string, func()) {
	ch := make(chan string, 64)
	l.mu.Lock()
	if len(l.subs) >= maxLogSubscribers {
		l.mu.Unlock()
		return nil, func() {}
	}
	l.subs[ch] = struct{}{}
	l.subCount.Store(int32(len(l.subs)))
	l.mu.Unlock()
	return ch, func() {
		l.mu.Lock()
		delete(l.subs, ch)
		l.subCount.Store(int32(len(l.subs)))
		l.mu.Unlock()
	}
}
