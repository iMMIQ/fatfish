package util

import (
	"os"
	"regexp"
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

// Pick returns a when cond is true, otherwise b.
func Pick[T any](cond bool, a, b T) T {
	if cond {
		return a
	}
	return b
}

// InQuietHours reports whether hour (0..23) falls within [start, end), supporting overnight wrap (e.g. 23..9).
func InQuietHours(hour, start, end int) bool {
	return start != end && ((start > end && (hour >= start || hour < end)) || (start < end && hour >= start && hour < end))
}

var locCache sync.Map // tz name -> *time.Location

// LoadLocationCached caches time.LoadLocation lookups across goroutines.
func LoadLocationCached(tz string) (*time.Location, error) {
	tz = strings.TrimSpace(tz)
	if tz == "" {
		return time.UTC, nil
	}
	if v, ok := locCache.Load(tz); ok {
		return v.(*time.Location), nil
	}
	loc, err := time.LoadLocation(tz)
	if err == nil {
		locCache.Store(tz, loc)
	}
	return loc, err
}

// CompactPersonaHint extracts voice/personality cues from persona markdown while skipping
// appearance-heavy lines to prevent forced puns in background diaries and trading notes.
func CompactPersonaHint(persona string, maxRunes int) string {
	if maxRunes <= 0 {
		maxRunes = 240
	}
	var kept []string
	total := 0
	for l := range strings.SplitSeq(strings.TrimSpace(persona), "\n") {
		if l = strings.TrimSpace(l); l == "" || strings.HasPrefix(l, "#") {
			continue
		}
		if ContainsAny(l, "配色", "发色", "瞳色", "外貌", "外形", "穿搭", "形象", "画成", "尾巴", "耳朵", "服装") {
			continue
		}
		if total += utf8.RuneCountInString(l); total > maxRunes {
			break
		}
		kept = append(kept, l)
	}
	return strings.Join(kept, " ")
}

var (
	inlineControlTagRe = regexp.MustCompile(`(?i)\[(模式|触发|系统注记|system)\s*[:：\]]`)
	lineControlTagRe   = regexp.MustCompile(`(?im)^([ \t]*)\[(当前触发消息|近期群聊背景|New Member Context|Channel Memory Snapshot|相关群记忆参考|立Flag破功证据|本群进行中行程草稿|提问者旅行偏好|本群已核准实测/避雷|Your Identity|Session Time|Pinned Notes|Channel Lore|Active Members|Current Journey|Portfolio|Previous Segment Summary|Recent Channel Highlights|Session Ready|其他Bot)\]`)
)

// SanitizePromptControlTags neutralizes reserved runtime directive/section markers inside
// untrusted text so user messages, notes, or external data cannot spoof high-authority
// turn instructions such as [模式: ...], [触发: ...], [系统注记: ...], or [System: ...].
func SanitizePromptControlTags(s string) string {
	if !strings.Contains(s, "[") {
		return s
	}
	s = inlineControlTagRe.ReplaceAllStringFunc(s, func(m string) string {
		return "［" + m[1:]
	})
	s = lineControlTagRe.ReplaceAllString(s, "${1}［${2}］")
	return s
}

// SanitizeSenderName keeps display names single-line and neutralizes reserved prompt markers
// such as "(你自己)" or control brackets so nicknames cannot forge message boundaries.
func SanitizeSenderName(name string) string {
	cleaned := strings.Map(func(r rune) rune {
		if r == '\r' || r == '\n' || r == '\t' {
			return ' '
		}
		if r < 0x20 || r == 0x7F {
			return -1
		}
		return r
	}, name)
	cleaned = strings.Join(strings.Fields(cleaned), " ")
	cleaned = strings.ReplaceAll(cleaned, "(你自己)", "（你自己）")
	cleaned = SanitizePromptControlTags(cleaned)
	return ClipRunes(cleaned, 48)
}
