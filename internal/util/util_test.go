package util

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestClipAndExtractHelpers(t *testing.T) {
	if got := ClipRunes("  hello world  ", 5); got != "he..." {
		t.Fatalf("ClipRunes(5) = %q, want %q", got, "he...")
	}
	if got := ClipRunes("你好世界测试", 4); got != "你..." {
		t.Fatalf("ClipRunes(CJK 4) = %q, want %q", got, "你...")
	}
	if got := ClipRunes("abc", 3); got != "abc" {
		t.Fatalf("ClipRunes(exact) = %q", got)
	}
	if got := ClipRunes("abcd", 2); got != "ab" {
		t.Fatalf("ClipRunes(<=3) = %q, want ab", got)
	}
	if got := ClipSingleLine("a\n\t  b   c", 20); got != "a b c" {
		t.Fatalf("ClipSingleLine = %q", got)
	}
	if got := ExtractJSONObject("```json\n{\"ok\":true}\n```"); got != `{"ok":true}` {
		t.Fatalf("ExtractJSONObject = %q", got)
	}
	if !ContainsAny("hello world", "", "foo", "world") || ContainsAny("hello", "xyz") {
		t.Fatal("ContainsAny mismatch")
	}
	if Pick(true, 1, 2) != 1 || Pick(false, 1, 2) != 2 {
		t.Fatal("Pick mismatch")
	}
}

func TestWriteFileAtomicWaitGroupAndParallel(t *testing.T) {
	p := filepath.Join(t.TempDir(), "state.txt")
	if err := WriteFileAtomic(p, []byte("v1"), 0o600); err != nil {
		t.Fatalf("WriteFileAtomic: %v", err)
	}
	if raw, err := os.ReadFile(p); err != nil || string(raw) != "v1" {
		t.Fatalf("read back = %q err=%v", string(raw), err)
	}
	var sum atomic.Int32
	RunParallel(
		func() { sum.Add(1) },
		nil,
		func() { sum.Add(2) },
	)
	if sum.Load() != 3 {
		t.Fatalf("RunParallel sum = %d, want 3", sum.Load())
	}
	var wg sync.WaitGroup
	wg.Add(1)
	if WaitGroupTimeout(&wg, 15*time.Millisecond) {
		t.Fatal("expected WaitGroupTimeout to expire")
	}
	wg.Done()
	if !WaitGroupTimeout(&wg, time.Second) {
		t.Fatal("expected WaitGroupTimeout to succeed after Done")
	}
}

func TestQuietHoursLocationAndPersonaHint(t *testing.T) {
	// Overnight wrap 23..9
	if !InQuietHours(23, 23, 9) || !InQuietHours(0, 23, 9) || !InQuietHours(8, 23, 9) || InQuietHours(9, 23, 9) || InQuietHours(15, 23, 9) {
		t.Fatal("overnight InQuietHours mismatch")
	}
	// Daytime window 12..14
	if !InQuietHours(12, 12, 14) || !InQuietHours(13, 12, 14) || InQuietHours(14, 12, 14) || InQuietHours(10, 12, 14) {
		t.Fatal("daytime InQuietHours mismatch")
	}
	// Disabled when start == end
	if InQuietHours(10, 10, 10) {
		t.Fatal("expected disabled quiet hours when start == end")
	}
	loc1, err := LoadLocationCached("Asia/Shanghai")
	if err != nil || loc1 == nil {
		t.Fatalf("LoadLocationCached(Asia/Shanghai): %v", err)
	}
	loc2, err := LoadLocationCached("Asia/Shanghai")
	if err != nil || loc1 != loc2 {
		t.Fatalf("expected cached *time.Location pointer reuse")
	}
	if _, err := LoadLocationCached("Not/A_Zone"); err == nil {
		t.Fatal("expected invalid timezone error")
	}
	hint := CompactPersonaHint("# Title\n外貌配色和尾巴设定\n嘴硬心软，说话短句接地气。", 100)
	if strings.Contains(hint, "尾巴") || !strings.Contains(hint, "嘴硬心软") {
		t.Fatalf("unexpected CompactPersonaHint: %q", hint)
	}
}
