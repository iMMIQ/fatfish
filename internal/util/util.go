package util

import (
	"os"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

// ClipRunes truncates s to at most maxRunes runes, appending "..." when truncated.
func ClipRunes(s string, maxRunes int) string {
	s = strings.TrimSpace(s)
	if maxRunes <= 0 || s == "" {
		return ""
	}
	if len(s) <= maxRunes {
		return s
	}
	if utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	keep := maxRunes
	appendDots := maxRunes > 3
	if appendDots {
		keep = maxRunes - 3
	}
	byteIdx := 0
	for n := 0; n < keep && byteIdx < len(s); n++ {
		_, sz := utf8.DecodeRuneInString(s[byteIdx:])
		byteIdx += sz
	}
	if appendDots {
		return s[:byteIdx] + "..."
	}
	return s[:byteIdx]
}

// ClipSingleLine collapses whitespace into single spaces and truncates to maxRunes runes.
func ClipSingleLine(s string, maxRunes int) string {
	return ClipRunes(strings.Join(strings.Fields(s), " "), maxRunes)
}

// ExtractJSONObject returns the outermost {...} slice inside s (e.g. stripping markdown fences).
func ExtractJSONObject(s string) string {
	start := strings.IndexByte(s, '{')
	end := strings.LastIndexByte(s, '}')
	if start >= 0 && end > start {
		return s[start : end+1]
	}
	return s
}

// WriteFileAtomic writes data to path via a sibling temp file + atomic rename.
func WriteFileAtomic(path string, data []byte, perm os.FileMode) error {
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, perm); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

// WaitGroupTimeout waits for wg up to timeout, returning true if it finished in time.
func WaitGroupTimeout(wg *sync.WaitGroup, timeout time.Duration) bool {
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	if timeout <= 0 {
		<-done
		return true
	}
	t := time.NewTimer(timeout)
	defer t.Stop()
	select {
	case <-done:
		return true
	case <-t.C:
		return false
	}
}

// ContainsAny reports whether s contains any substring in subs.
func ContainsAny(s string, subs ...string) bool {
	for _, sub := range subs {
		if sub != "" && strings.Contains(s, sub) {
			return true
		}
	}
	return false
}

// RunParallel runs fns concurrently and waits for all of them to complete.
func RunParallel(fns ...func()) {
	var wg sync.WaitGroup
	for _, fn := range fns {
		if fn != nil {
			wg.Go(fn)
		}
	}
	wg.Wait()
}
