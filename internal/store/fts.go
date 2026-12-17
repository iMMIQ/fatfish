package store

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"unicode"
)

// FTSChannelKey returns a compact, strictly ASCII alphanumeric token uniquely representing ch
// for indexed FTS5 channel pre-filtering under unicode61 (which treats ':' and '_' as separators).
func FTSChannelKey(ch string) string {
	sum := sha256.Sum256([]byte(ch))
	var out [18]byte
	out[0], out[1] = 'c', 'h'
	hex.Encode(out[2:], sum[:8])
	return string(out[:])
}

// TokenizeCJK converts mixed CJK + ASCII text into space-delimited tokens for SQLite FTS5 unicode61.
// - ASCII alphanumeric/identifier runs are preserved intact (lowercased).
// - CJK runs emit overlapping bigrams, plus unigram for single-character CJK runs.
// Streams directly into a single pre-sized strings.Builder to minimize heap allocations.
func TokenizeCJK(input string) string {
	if input == "" {
		return ""
	}
	var out strings.Builder
	out.Grow(len(input) * 2)
	var prevCJK rune
	cjkLen := 0
	inASCII := false

	sep := func() {
		if out.Len() > 0 {
			out.WriteByte(' ')
		}
	}
	flushCJK := func() {
		if cjkLen == 1 {
			sep()
			out.WriteRune(prevCJK)
		}
		cjkLen = 0
		prevCJK = 0
	}

	for _, r := range input {
		switch {
		case isCJK(r):
			inASCII = false
			if cjkLen > 0 {
				sep()
				out.WriteRune(prevCJK)
				out.WriteRune(r)
			}
			prevCJK = r
			cjkLen++
		case isASCIIToken(r):
			flushCJK()
			if !inASCII {
				sep()
				inASCII = true
			}
			if r >= 'A' && r <= 'Z' {
				r += 'a' - 'A'
			}
			out.WriteByte(byte(r))
		default:
			inASCII = false
			flushCJK()
		}
	}
	flushCJK()
	return out.String()
}

// BuildFTSQuery builds a safe SQLite FTS5 MATCH expression from user query text.
// Uses quoted token terms joined by OR (or AND if requireAll is true) to prevent FTS5 syntax errors.
func BuildFTSQuery(query string, requireAll bool) string {
	return buildFTSQueryTokens(strings.Fields(TokenizeCJK(query)), requireAll, false)
}

var ftsStopTokens = map[string]bool{
	"什么": true, "怎么": true, "那个": true, "这个": true, "一下": true, "可以": true,
	"是不": true, "不是": true, "是否": true, "有没": true, "没有": true, "请问": true, "帮我": true,
	"之前": true, "上次": true, "以前": true, "最近": true, "群里": true, "群友": true,
	"大家": true, "来着": true, "记得": true, "还记": true, "推荐": true, "说过": true,
	"聊过": true, "发过": true, "知道": true, "意思": true, "黑话": true, "关于": true,
	"一个": true, "还有": true, "就是": true, "还是": true, "么样": true, "如何": true,
}

// BuildFTSQueryFiltered removes high-frequency conversational filler tokens when informative
// tokens remain, improving both precision (AND) and noise resilience (OR) on natural-language queries.
func BuildFTSQueryFiltered(query string, requireAll bool) (ftsExpr string, keptCount int) {
	allToks := strings.Fields(TokenizeCJK(query))
	if len(allToks) == 0 {
		return "", 0
	}
	filtered := make([]string, 0, len(allToks))
	for _, t := range allToks {
		if !ftsStopTokens[t] {
			filtered = append(filtered, t)
		}
	}
	if len(filtered) == 0 {
		filtered = allToks
	}
	seen := make(map[string]struct{}, len(filtered))
	uniq := make([]string, 0, min(len(filtered), 24))
	for _, t := range filtered {
		if _, ok := seen[t]; !ok {
			seen[t] = struct{}{}
			uniq = append(uniq, t)
			if len(uniq) >= 24 {
				break
			}
		}
	}
	return buildFTSQueryTokens(uniq, requireAll, true), len(uniq)
}

func buildFTSQueryTokens(toks []string, requireAll, alreadyUnique bool) string {
	if len(toks) == 0 {
		return ""
	}
	var seen map[string]struct{}
	if !alreadyUnique {
		seen = make(map[string]struct{}, len(toks))
	}
	op := " OR "
	if requireAll {
		op = " AND "
	}
	var b strings.Builder
	b.Grow(len(toks) * 10)
	count := 0
	for _, t := range toks {
		if !alreadyUnique {
			if _, ok := seen[t]; ok {
				continue
			}
			seen[t] = struct{}{}
		}
		if count > 0 {
			b.WriteString(op)
		}
		b.WriteByte('"')
		if strings.IndexByte(t, '"') >= 0 {
			b.WriteString(strings.ReplaceAll(t, `"`, `""`))
		} else {
			b.WriteString(t)
		}
		b.WriteByte('"')
		count++
		if count >= 24 {
			break
		}
	}
	return b.String()
}

func isCJK(r rune) bool {
	return unicode.In(r, unicode.Han, unicode.Hiragana, unicode.Katakana, unicode.Hangul)
}

func isASCIIToken(r rune) bool {
	return (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '-'
}
