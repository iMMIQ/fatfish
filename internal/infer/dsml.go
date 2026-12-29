package infer

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
)

var (
	// Matches DeepSeek leaked DSML tags using fullwidth '｜' (U+FF5C) or ASCII '|'.
	dsmlMarkerRe = regexp.MustCompile(`<[｜|]{1,2}\s*DSML\s*[｜|]{1,2}`)
	dsmlInvokeRe = regexp.MustCompile(`(?s)<[｜|]{1,2}\s*DSML\s*[｜|]{1,2}\s*invoke\s+name="([^"]+)"\s*>(.*?)(?:</[｜|]{1,2}\s*DSML\s*[｜|]{1,2}\s*invoke\s*>|$)`)
	dsmlParamRe  = regexp.MustCompile(`(?s)<[｜|]{1,2}\s*DSML\s*[｜|]{1,2}\s*parameter\s+name="([^"]+)"(?:\s+string="(true|false)")?\s*>(.*?)</[｜|]{1,2}\s*DSML\s*[｜|]{1,2}\s*parameter\s*>`)
	dsmlBlockRe  = regexp.MustCompile(`(?s)<[｜|]{1,2}\s*DSML\s*[｜|]{1,2}[^>]*>.*$`)
)

// ContainsDSMLToolLeak reports whether s contains raw leaked DeepSeek DSML tool-call markup.
func ContainsDSMLToolLeak(s string) bool {
	return s != "" && dsmlMarkerRe.MatchString(s)
}

// StripDSMLMarkup removes raw leaked DSML tool-call markup from model text so it never reaches end users.
func StripDSMLMarkup(s string) string {
	if !ContainsDSMLToolLeak(s) {
		return s
	}
	return strings.TrimSpace(dsmlBlockRe.ReplaceAllString(s, ""))
}

// ParseLeakedDSMLToolCalls recovers structured ToolCalls from leaked DeepSeek DSML XML blocks
// and returns the cleaned leading text alongside any recovered calls permitted by allowedTools.
func ParseLeakedDSMLToolCalls(content string, allowedTools map[string]bool) (string, []ToolCall) {
	if !ContainsDSMLToolLeak(content) {
		return content, nil
	}
	loc := dsmlMarkerRe.FindStringIndex(content)
	cleaned := strings.TrimSpace(content[:loc[0]])
	dsmlPart := content[loc[0]:]

	matches := dsmlInvokeRe.FindAllStringSubmatch(dsmlPart, -1)
	if len(matches) == 0 {
		return cleaned, nil
	}
	calls := make([]ToolCall, 0, len(matches))
	for i, m := range matches {
		name := strings.TrimSpace(m[1])
		if name == "" {
			continue
		}
		if len(allowedTools) > 0 && !allowedTools[name] {
			continue
		}
		params := make(map[string]any)
		for _, pm := range dsmlParamRe.FindAllStringSubmatch(m[2], -1) {
			k := strings.TrimSpace(pm[1])
			if k == "" {
				continue
			}
			isStr := pm[2] != "false"
			valRaw := pm[3]
			if !isStr {
				trimmed := strings.TrimSpace(valRaw)
				var decoded any
				if json.Unmarshal([]byte(trimmed), &decoded) == nil {
					params[k] = decoded
					continue
				}
			}
			params[k] = valRaw
		}
		argBytes, err := json.Marshal(params)
		if err != nil {
			continue
		}
		calls = append(calls, ToolCall{
			ID:   fmt.Sprintf("call_dsml_%d", i+1),
			Type: "function",
			Function: ToolCallFunction{
				Name:      name,
				Arguments: string(argBytes),
			},
		})
	}
	return cleaned, calls
}

func extractAllowedToolNames(req ChatRequest) map[string]bool {
	if len(req.Tools) > 0 {
		m := make(map[string]bool, len(req.Tools))
		for _, d := range req.Tools {
			if n := strings.TrimSpace(d.Function.Name); n != "" {
				m[n] = true
			}
		}
		return m
	}
	if len(req.PreencodedTools) > 0 {
		var defs []struct {
			Function struct {
				Name string `json:"name"`
			} `json:"function"`
		}
		if json.Unmarshal(req.PreencodedTools, &defs) == nil && len(defs) > 0 {
			m := make(map[string]bool, len(defs))
			for _, d := range defs {
				if n := strings.TrimSpace(d.Function.Name); n != "" {
					m[n] = true
				}
			}
			return m
		}
	}
	return nil
}
