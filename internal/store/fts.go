package store

import (
	"strings"
	"unicode"
)

// TokenizeCJK converts mixed CJK + ASCII text into space-delimited tokens for SQLite FTS5 unicode61.
// - ASCII alphanumeric/identifier runs are preserved intact (lowercased).
// - CJK runs emit overlapping bigrams, plus unigram for single-character CJK runs.
// Zero extra dictionary RAM, zero OOV misses on slang/nicknames/tickers.
func TokenizeCJK(input string) string {
	if input == "" {
		return ""
	}
	var tokens []string
	var asciiBuf strings.Builder
	var cjkRun []rune

	flushASCII := func() {
		if asciiBuf.Len() > 0 {
			tokens = append(tokens, strings.ToLower(asciiBuf.String()))
			asciiBuf.Reset()
		}
	}
	flushCJK := func() {
		n := len(cjkRun)
		if n == 0 {
			return
		}
		if n == 1 {
			tokens = append(tokens, string(cjkRun[0]))
		} else {
			for i := 0; i < n-1; i++ {
				tokens = append(tokens, string(cjkRun[i:i+2]))
			}
		}
		cjkRun = cjkRun[:0]
	}

	for _, r := range input {
		switch {
		case isCJK(r):
			flushASCII()
			cjkRun = append(cjkRun, r)
		case isASCIIToken(r):
			flushCJK()
			asciiBuf.WriteRune(r)
		default:
			flushASCII()
			flushCJK()
		}
	}
	flushASCII()
	flushCJK()
	return strings.Join(tokens, " ")
}

// BuildFTSQuery builds a safe SQLite FTS5 MATCH expression from user query text.
// Uses quoted token terms joined by OR (or AND if requireAll is true) to prevent FTS5 syntax errors.
func BuildFTSQuery(query string, requireAll bool) string {
	return buildFTSQueryTokens(strings.Fields(TokenizeCJK(query)), requireAll)
}

var ftsStopTokens = map[string]bool{
	"什么": true, "怎么": true, "那个": true, "这个": true, "一下": true, "可以": true,
	"是不是": true, "是否": true, "有没有": true, "没有": true, "请问": true, "帮我": true,
	"之前": true, "上次": true, "以前": true, "最近": true, "群里": true, "群友": true,
	"大家": true, "来着": true, "记得": true, "还记": true, "推荐": true, "说过": true,
	"聊过": true, "发过": true, "知道": true, "意思": true, "黑话": true, "关于": true,
	"一个": true, "还有": true, "就是": true, "还是": true, "怎么样": true, "如何": true,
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
	uniq := make([]string, 0, len(filtered))
	for _, t := range filtered {
		if _, ok := seen[t]; !ok {
			seen[t] = struct{}{}
			uniq = append(uniq, t)
			if len(uniq) >= 24 {
				break
			}
		}
	}
	return buildFTSQueryTokens(uniq, requireAll), len(uniq)
}

func buildFTSQueryTokens(toks []string, requireAll bool) string {
	if len(toks) == 0 {
		return ""
	}
	seen := make(map[string]struct{}, len(toks))
	quoted := make([]string, 0, len(toks))
	for _, t := range toks {
		if _, ok := seen[t]; ok {
			continue
		}
		seen[t] = struct{}{}
		esc := strings.ReplaceAll(t, `"`, `""`)
		quoted = append(quoted, `"`+esc+`"`)
		if len(quoted) >= 24 {
			break
		}
	}
	op := " OR "
	if requireAll {
		op = " AND "
	}
	return strings.Join(quoted, op)
}

func isCJK(r rune) bool {
	return unicode.In(r, unicode.Han, unicode.Hiragana, unicode.Katakana, unicode.Hangul)
}

func isASCIIToken(r rune) bool {
	return (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '-'
}
