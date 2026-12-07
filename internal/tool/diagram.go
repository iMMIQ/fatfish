package tool

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"html"
	"regexp"
	"strconv"
	"strings"

	"github.com/iMMIQ/fatfish/internal/svgrender"
)

// TreeNode defines a hierarchical node for org charts, family trees, or mind maps.
type TreeNode struct {
	Label, Sub string
	Children   []*TreeNode
}

// FlowNode defines one node in a flowchart / architecture / relationship diagram.
type FlowNode struct {
	ID, Label, Sub, Shape, Group string
}

// FlowEdge defines a directed connection between two FlowNodes.
type FlowEdge struct {
	From, To, Label, Style string
}

// TimelineEvent defines one milestone on a vertical timeline diagram.
type TimelineEvent struct{ Date, Title, Desc string }

// DiagramStats summarizes rendered structural diagram elements for LLM feedback.
type DiagramStats struct {
	Nodes, Edges, Events, Depth int
	Truncated                   bool
}

var (
	flowGroupTints = []struct{ fill, border, text string }{
		{"#EFF6FF", "#93C5FD", "#1E40AF"},
		{"#ECFDF5", "#6EE7B7", "#065F46"},
		{"#FFFBEB", "#FCD34D", "#92400E"},
		{"#F5F3FF", "#C4B5FD", "#5B21B6"},
	}
	flowShapeAttrs = map[string]string{
		"diamond": `shape=diamond, style="filled", fillcolor="#FFFBEB", color="#D97706", penwidth=1.5`,
		"pill":    `shape=box, style="rounded,filled", fillcolor="#ECFDF5", color="#059669", penwidth=1.6`,
		"circle":  `shape=ellipse, style="filled", fillcolor="#EFF6FF", color="#2563EB", penwidth=1.6`,
		"rect":    `shape=box, style="filled", fillcolor="#FFFFFF", color="#64748B", penwidth=1.4`,
		"rounded": `shape=box, style="rounded,filled", fillcolor="#FFFFFF", color="#94A3B8", penwidth=1.4`,
	}
	dotQuoteRepl  = strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)
	dotRecordRepl = strings.NewReplacer(`\`, `\\`, `"`, `\"`, "{", `\{`, "}", `\}`, "|", `\|`, "<", `\<`, ">", `\>`, "\n", `\n`)
)

func dotQuote(s string) string { return `"` + dotQuoteRepl.Replace(s) + `"` }

func dotHTMLLabel(label, sub, subColor string, maxW float64) (string, bool) {
	lLines, lTrunc := svgrender.WrapText(label, maxW, 13, 3)
	if len(lLines) == 0 {
		lLines = []string{label}
	}
	var b strings.Builder
	b.WriteByte('<')
	for i, ln := range lLines {
		fmt.Fprintf(&b, "%s<B>%s</B>", pick(i > 0, "<BR/>", ""), html.EscapeString(ln))
	}
	sLines, sTrunc := svgrender.WrapText(sub, maxW, 11, 2)
	for _, ln := range sLines {
		fmt.Fprintf(&b, `<BR/><FONT POINT-SIZE="10" COLOR="%s">%s</FONT>`, subColor, html.EscapeString(ln))
	}
	b.WriteByte('>')
	return b.String(), lTrunc || sTrunc
}

// RenderTreeWithStats renders a top-down hierarchical org chart / tree via Graphviz DOT.
func (c *ChartRenderer) RenderTreeWithStats(title, subtitle string, root *TreeNode) ([]byte, DiagramStats, error) {
	var stats DiagramStats
	if root == nil || strings.TrimSpace(root.Label) == "" {
		return nil, stats, errors.New("chart.tree: root node with non-empty label is required")
	}
	if err := c.VerifyFont(); err != nil {
		return nil, stats, err
	}

	type tNode struct {
		id, label, sub string
		depth, br      int
		children       []*tNode
	}
	nodeCount := 0
	var prune func(n *TreeNode, depth, br int) *tNode
	prune = func(n *TreeNode, depth, br int) *tNode {
		if n == nil || depth >= 6 || nodeCount >= 64 {
			stats.Truncated = stats.Truncated || n != nil
			return nil
		}
		tn := &tNode{id: fmt.Sprintf("n%d", nodeCount), label: cmp.Or(c.sanitizeText(n.Label), "(未命名)"), sub: c.sanitizeText(n.Sub), depth: depth, br: br}
		nodeCount++
		stats.Depth = max(stats.Depth, depth+1)
		for ci, ch := range n.Children {
			if built := prune(ch, depth+1, pick(depth == 0, ci, br)); built != nil {
				tn.children = append(tn.children, built)
			}
		}
		return tn
	}
	tr := prune(root, 0, 0)
	stats.Nodes, stats.Edges = nodeCount, max(0, nodeCount-1)

	var dot strings.Builder
	dot.WriteString("digraph Tree {\n" +
		`  graph [rankdir=TB, bgcolor="transparent", fontname="Noto Sans SC", nodesep=0.35, ranksep=0.55, pad=0.2];` + "\n" +
		`  node [shape=box, style="rounded,filled", fillcolor="#FFFFFF", color="#CBD5E1", fontname="Noto Sans SC", fontsize=12, fontcolor="#0F172A", margin="0.18,0.11"];` + "\n" +
		`  edge [color="#94A3B8", penwidth=1.4, arrowsize=0.65];` + "\n")

	var emit func(n *tNode)
	emit = func(n *tNode) {
		col := chartColors[n.br%len(chartColors)]
		hl, trc := dotHTMLLabel(n.label, n.sub, pick(n.depth == 0, "#CBD5E1", "#64748B"), pick(n.depth == 0, 240.0, 180.0))
		stats.Truncated = stats.Truncated || trc
		if n.depth == 0 {
			fmt.Fprintf(&dot, `  %s [label=%s, fillcolor="#0F172A", fontcolor="#FFFFFF", color="#2563EB", penwidth=1.8];`+"\n", n.id, hl)
		} else {
			fmt.Fprintf(&dot, `  %s [label=%s, color=%q, penwidth=1.5];`+"\n", n.id, hl, col)
		}
		allLeaves := len(n.children) >= 5
		for _, ch := range n.children {
			if len(ch.children) > 0 {
				allLeaves = false
				break
			}
		}
		if allLeaves {
			parts := make([]string, len(n.children))
			for i, ch := range n.children {
				parts[i] = dotRecordRepl.Replace(pick(ch.sub != "", ch.label+" · "+ch.sub, ch.label))
			}
			fmt.Fprintf(&dot, `  %s_l [shape=record, style="rounded,filled", fillcolor="#FFFFFF", color=%q, penwidth=1.3, label="{%s}"];`+"\n  %s -> %s_l;\n",
				n.id, col, strings.Join(parts, "|"), n.id, n.id)
			return
		}
		for _, ch := range n.children {
			emit(ch)
			fmt.Fprintf(&dot, "  %s -> %s;\n", n.id, ch.id)
		}
	}
	emit(tr)
	dot.WriteString("}\n")

	pngBytes, err := svgrender.RenderDOTWithHeader(context.Background(), c.sanitizeText(title), c.sanitizeText(subtitle), dot.String(), c.fontPath, 840, 380)
	return pngBytes, stats, err
}

// RenderFlowWithStats renders a directed flowchart / architecture diagram via Graphviz DOT.
func (c *ChartRenderer) RenderFlowWithStats(title, subtitle, direction string, nodes []FlowNode, edges []FlowEdge) ([]byte, DiagramStats, error) {
	var stats DiagramStats
	nodeMap := make(map[string]int, len(nodes))
	cleanNodes := make([]FlowNode, 0, len(nodes))
	addNode := func(n FlowNode) {
		n.ID = strings.TrimSpace(n.ID)
		if _, ok := nodeMap[n.ID]; n.ID == "" || ok {
			return
		}
		n.Label, n.Shape = cmp.Or(strings.TrimSpace(n.Label), n.ID), cmp.Or(n.Shape, "rounded")
		nodeMap[n.ID] = len(cleanNodes)
		cleanNodes = append(cleanNodes, n)
	}
	for _, n := range nodes {
		addNode(n)
	}
	cleanEdges := make([]FlowEdge, 0, len(edges))
	for _, e := range edges {
		if e.From, e.To = strings.TrimSpace(e.From), strings.TrimSpace(e.To); e.From == "" || e.To == "" {
			continue
		}
		addNode(FlowNode{ID: e.From})
		addNode(FlowNode{ID: e.To})
		e.Style = cmp.Or(e.Style, "solid")
		cleanEdges = append(cleanEdges, e)
	}
	if len(cleanNodes) == 0 {
		return nil, stats, errors.New("chart.flow: at least one node or edge is required")
	}
	if err := c.VerifyFont(); err != nil {
		return nil, stats, err
	}
	if len(cleanNodes) > 48 {
		cleanNodes, stats.Truncated = cleanNodes[:48], true
		nodeMap = make(map[string]int, len(cleanNodes))
		for i, n := range cleanNodes {
			nodeMap[n.ID] = i
		}
		kept := cleanEdges[:0]
		for _, e := range cleanEdges {
			if _, ok1 := nodeMap[e.From]; ok1 {
				if _, ok2 := nodeMap[e.To]; ok2 {
					kept = append(kept, e)
				}
			}
		}
		cleanEdges = kept
	}

	rankdir := "TB"
	if d := strings.ToUpper(strings.TrimSpace(direction)); d == "LR" || d == "RL" || d == "BT" {
		rankdir = d
	}
	var dot strings.Builder
	fmt.Fprintf(&dot, "digraph Flow {\n  graph [rankdir=%s, bgcolor=\"transparent\", fontname=\"Noto Sans SC\", nodesep=0.45, ranksep=0.6, pad=0.2];\n"+
		"  node [fontname=\"Noto Sans SC\", fontsize=12, fontcolor=\"#0F172A\", margin=\"0.18,0.11\"];\n"+
		"  edge [fontname=\"Noto Sans SC\", fontsize=10, fontcolor=\"#334155\", color=\"#64748B\", arrowsize=0.75];\n", rankdir)

	emitNode := func(indent string, idx int, n FlowNode) {
		hl, trc := dotHTMLLabel(cmp.Or(c.sanitizeText(n.Label), n.ID), c.sanitizeText(n.Sub), "#64748B", 180)
		stats.Truncated = stats.Truncated || trc
		fmt.Fprintf(&dot, "%sn%d [label=%s, %s];\n", indent, idx, hl, cmp.Or(flowShapeAttrs[n.Shape], flowShapeAttrs["rounded"]))
	}

	groups := make(map[string][]int)
	var groupOrder []string
	var ungrouped []int
	for i, n := range cleanNodes {
		if g := c.sanitizeText(n.Group); g != "" {
			if _, ok := groups[g]; !ok {
				groupOrder = append(groupOrder, g)
			}
			groups[g] = append(groups[g], i)
		} else {
			ungrouped = append(ungrouped, i)
		}
	}
	for gi, g := range groupOrder {
		t := flowGroupTints[gi%len(flowGroupTints)]
		fmt.Fprintf(&dot, "  subgraph cluster_%d {\n    label=%s; style=\"rounded,filled\"; fillcolor=%q; color=%q; fontcolor=%q; fontname=\"Noto Sans SC\"; fontsize=11; margin=14;\n",
			gi, dotQuote(g), t.fill, t.border, t.text)
		for _, idx := range groups[g] {
			emitNode("    ", idx, cleanNodes[idx])
		}
		dot.WriteString("  }\n")
	}
	for _, idx := range ungrouped {
		emitNode("  ", idx, cleanNodes[idx])
	}
	for _, e := range cleanEdges {
		var attrs []string
		switch e.Style {
		case "dashed":
			attrs = append(attrs, `style="dashed"`)
		case "thick":
			attrs = append(attrs, `style="bold"`, `penwidth=2.2`, `color="#2563EB"`)
		}
		if lbl := c.sanitizeText(e.Label); lbl != "" {
			attrs = append(attrs, "label="+dotQuote(" "+lbl+" "))
		}
		fmt.Fprintf(&dot, "  n%d -> n%d [%s];\n", nodeMap[e.From], nodeMap[e.To], strings.Join(attrs, ", "))
	}
	dot.WriteString("}\n")

	stats.Nodes, stats.Edges, stats.Depth = len(cleanNodes), len(cleanEdges), flowGraphDepth(len(cleanNodes), cleanEdges, nodeMap)
	pngBytes, err := svgrender.RenderDOTWithHeader(context.Background(), c.sanitizeText(title), c.sanitizeText(subtitle), dot.String(), c.fontPath, 840, 360)
	return pngBytes, stats, err
}

func flowGraphDepth(n int, edges []FlowEdge, nodeMap map[string]int) int {
	adj, inDeg := make([][]int, n), make([]int, n)
	for _, e := range edges {
		if u, v := nodeMap[e.From], nodeMap[e.To]; u != v {
			adj[u], inDeg[v] = append(adj[u], v), inDeg[v]+1
		}
	}
	dist, vis, maxD := make([]int, n), make([]bool, n), 0
	var q []int
	for i, d := range inDeg {
		if d == 0 {
			q = append(q, i)
		}
	}
	if len(q) == 0 && n > 0 {
		q = []int{0}
	}
	for len(q) > 0 {
		u := q[0]
		q = q[1:]
		if vis[u] {
			continue
		}
		vis[u] = true
		for _, v := range adj[u] {
			if !vis[v] {
				dist[v] = max(dist[v], dist[u]+1)
				maxD = max(maxD, dist[v])
				if inDeg[v]--; inDeg[v] <= 0 {
					q = append(q, v)
				}
			}
		}
	}
	return maxD + 1
}

// RenderTimelineWithStats renders a vertical timeline PNG directly via SVG.
func (c *ChartRenderer) RenderTimelineWithStats(title, subtitle string, events []TimelineEvent) ([]byte, DiagramStats, error) {
	var stats DiagramStats
	if len(events) == 0 {
		return nil, stats, errors.New("chart.timeline: events must be non-empty")
	}
	if len(events) > 20 {
		events, stats.Truncated = events[:20], true
	}

	title, subtitle = c.sanitizeText(title), c.sanitizeText(subtitle)
	const W, outerPad, dateColW, cardInner, lineH = 900, 28, 148, 18, 21
	const spineX, cardX0, cardX1 = outerPad + dateColW + 24, outerPad + dateColW + 50, W - outerPad
	cardTextW := float64(cardX1 - cardX0 - cardInner*2)

	type laidEv struct {
		date           string
		tLines, dLines []string
		h              int
	}
	laid, totalH := make([]laidEv, 0, len(events)), 0
	for _, ev := range events {
		dt, ti, de := c.sanitizeText(ev.Date), c.sanitizeText(ev.Title), c.sanitizeText(ev.Desc)
		if ti == "" && de == "" {
			continue
		}
		if ti == "" {
			ti, de = de, ""
		}
		tl, tT := svgrender.WrapText(ti, cardTextW, 15, 2)
		dl, dT := svgrender.WrapText(de, cardTextW, 13, 5)
		stats.Truncated = stats.Truncated || tT || dT
		h := max(54, 30+len(tl)*22+pick(len(dl) > 0, 6+len(dl)*lineH, 0))
		laid, totalH = append(laid, laidEv{dt, tl, dl, h}), totalH+h+14
	}
	if len(laid) == 0 {
		return nil, stats, errors.New("chart.timeline: no valid non-empty events")
	}

	hdrH := pick(subtitle != "", 84, 64)
	H := max(360, hdrH+24+totalH+outerPad)
	if H > 3400 {
		H, stats.Truncated = 3400, true
	}

	b := c.newSVG(W, H, "#F8FAFC")
	hdrH = b.Header("#0F172A", firstLine(title, float64(W-48), 22), firstLine(subtitle, float64(W-48), 13))
	b.Rect(0, float64(hdrH-4), float64(W), 4, "#2563EB", "", 0, 0)

	startY := hdrH + 24
	curY, firstDotY, lastDotY, visible := startY, startY+26, startY+26, 0
	for _, ev := range laid {
		if curY+ev.h > H-outerPad {
			stats.Truncated = true
			break
		}
		lastDotY, curY, visible = curY+26, curY+ev.h+14, visible+1
	}
	if visible > 1 {
		b.Line(float64(spineX), float64(firstDotY), float64(spineX), float64(lastDotY), "#CBD5E1", 2.5, "")
	}

	curY = startY
	for i := range visible {
		ev, col, dotY := laid[i], chartColors[i%len(chartColors)], curY+26
		if dt := firstLine(ev.date, float64(dateColW-14), 13); dt != "" {
			pw := svgrender.TextWidth(dt, 13) + 18
			px0 := float64(spineX-18) - pw
			b.Rect(px0, float64(dotY-13), pw, 26, "#FFFFFF", col, 1.3, 12)
			b.Text(px0+9, float64(dotY+5), 13, col, "", "700", dt)
		}
		b.Circle(float64(spineX), float64(dotY), 8.5, "#FFFFFF", "", 0)
		b.Circle(float64(spineX), float64(dotY), 5.8, col, "", 0)
		b.Rect(float64(cardX0), float64(curY), float64(cardX1-cardX0), float64(ev.h), "#FFFFFF", "#E2E8F0", 1.2, 8)
		b.Rect(float64(cardX0), float64(curY+6), 4.5, float64(ev.h-12), col, "", 0, 2)
		ty := curY + 28
		for _, ln := range ev.tLines {
			b.Text(float64(cardX0+cardInner), float64(ty), 15, "#0F172A", "", "700", ln)
			ty += 22
		}
		for li, ln := range ev.dLines {
			b.Text(float64(cardX0+cardInner), float64(ty+3+li*lineH), 13, "#334155", "", "", ln)
		}
		curY += ev.h + 14
	}
	stats.Events = visible
	pngBytes, err := c.renderSVG(b)
	return pngBytes, stats, err
}

// --- Pure-Go Mermaid Subset Parser (flowchart/graph, pie, timeline) ---

type parsedMermaid struct {
	kind, direction, title string
	nodes                  []FlowNode
	edges                  []FlowEdge
	pieLabels              []string
	pieValues              []float64
	events                 []TimelineEvent
}

var (
	reMermaidPieItem = regexp.MustCompile(`^\s*"([^"]+)"\s*:\s*([0-9]+(?:\.[0-9]+)?)\s*$`)
	reMermaidEdgeOp  = regexp.MustCompile(`(-->|--->|-\.->|==>|---|--[^>]+-->|-\.[^.]+\.->|==[^=]+==>)`)
)

// ParseMermaid parses common Mermaid syntax (flowchart/graph, pie, timeline) into native chart models.
func ParseMermaid(src string) (*parsedMermaid, error) {
	var lines []string
	for _, ln := range strings.Split(strings.ReplaceAll(src, "\r\n", "\n"), "\n") {
		if idx := strings.Index(ln, "%%"); idx >= 0 {
			ln = ln[:idx]
		}
		if ln = strings.TrimSpace(ln); ln != "" {
			lines = append(lines, ln)
		}
	}
	if len(lines) == 0 {
		return nil, errors.New("chart.mermaid: empty diagram source")
	}
	var frontTitle string
	if lines[0] == "---" {
		for i := 1; i < len(lines); i++ {
			if lines[i] == "---" {
				lines = lines[i+1:]
				break
			}
			if strings.HasPrefix(strings.ToLower(lines[i]), "title:") {
				frontTitle = strings.Trim(strings.TrimSpace(lines[i][6:]), `"'`)
			}
		}
	}
	if len(lines) == 0 {
		return nil, errors.New("chart.mermaid: missing diagram header")
	}
	switch headLow := strings.ToLower(lines[0]); {
	case strings.HasPrefix(headLow, "pie"):
		pm := &parsedMermaid{kind: "pie", title: frontTitle}
		if idx := strings.Index(headLow, "title "); idx >= 0 {
			pm.title = strings.TrimSpace(lines[0][idx+6:])
		}
		for _, ln := range lines[1:] {
			if strings.HasPrefix(strings.ToLower(ln), "title ") {
				pm.title = strings.TrimSpace(ln[6:])
			} else if m := reMermaidPieItem.FindStringSubmatch(ln); m != nil {
				if v, err := strconv.ParseFloat(m[2], 64); err == nil {
					pm.pieLabels, pm.pieValues = append(pm.pieLabels, m[1]), append(pm.pieValues, v)
				}
			}
		}
		if len(pm.pieValues) == 0 {
			return nil, errors.New("chart.mermaid: pie chart has no valid '\"label\" : value' entries")
		}
		return pm, nil
	case strings.HasPrefix(headLow, "timeline"):
		pm := &parsedMermaid{kind: "timeline", title: frontTitle}
		for _, ln := range lines[1:] {
			low := strings.ToLower(ln)
			if strings.HasPrefix(low, "title ") {
				pm.title = strings.TrimSpace(ln[6:])
			} else if !strings.HasPrefix(low, "section ") {
				if p := strings.Split(ln, ":"); len(p) >= 2 {
					pm.events = append(pm.events, TimelineEvent{strings.TrimSpace(p[0]), strings.TrimSpace(p[1]), strings.TrimSpace(strings.Join(p[2:], " · "))})
				}
			}
		}
		if len(pm.events) == 0 {
			return nil, errors.New("chart.mermaid: timeline has no valid 'date : event' entries")
		}
		return pm, nil
	case strings.HasPrefix(headLow, "flowchart") || strings.HasPrefix(headLow, "graph"):
		return parseMermaidFlow(lines, frontTitle)
	default:
		return nil, fmt.Errorf("chart.mermaid: unsupported diagram header %q (supported: flowchart/graph TD|LR, pie, timeline)", lines[0])
	}
}

func parseMermaidFlow(lines []string, frontTitle string) (*parsedMermaid, error) {
	pm := &parsedMermaid{kind: "flow", direction: "TB", title: frontTitle}
	if fields := strings.Fields(lines[0]); len(fields) >= 2 {
		switch d := strings.ToUpper(strings.TrimSuffix(fields[1], ";")); d {
		case "TD", "TB", "LR", "RL", "BT":
			pm.direction = d
		}
	}
	nodeIdx := make(map[string]int)
	var grpStack []string
	upsert := func(n FlowNode) {
		if n.ID == "" {
			return
		}
		if len(grpStack) > 0 && n.Group == "" {
			n.Group = grpStack[len(grpStack)-1]
		}
		if idx, ok := nodeIdx[n.ID]; ok {
			ex := &pm.nodes[idx]
			if n.Label != "" && (ex.Label == "" || ex.Label == ex.ID) {
				ex.Label = n.Label
			}
			ex.Sub, ex.Group = cmp.Or(ex.Sub, n.Sub), cmp.Or(ex.Group, n.Group)
			if n.Shape != "" && (ex.Shape == "" || ex.Shape == "rounded") {
				ex.Shape = n.Shape
			}
			return
		}
		n.Label, n.Shape = cmp.Or(n.Label, n.ID), cmp.Or(n.Shape, "rounded")
		nodeIdx[n.ID] = len(pm.nodes)
		pm.nodes = append(pm.nodes, n)
	}
	for _, rawLn := range lines[1:] {
		for _, stmt := range strings.Split(rawLn, ";") {
			stmt = strings.TrimSpace(stmt)
			low := strings.ToLower(stmt)
			if stmt == "" || strings.HasPrefix(low, "classdef ") || strings.HasPrefix(low, "class ") ||
				strings.HasPrefix(low, "style ") || strings.HasPrefix(low, "linkstyle ") ||
				strings.HasPrefix(low, "click ") || strings.HasPrefix(low, "direction ") {
				continue
			}
			if strings.HasPrefix(low, "subgraph ") {
				g := strings.TrimSpace(stmt[9:])
				if lb := strings.IndexByte(g, '['); lb >= 0 && strings.HasSuffix(g, "]") {
					g = strings.TrimSpace(g[lb+1 : len(g)-1])
				}
				grpStack = append(grpStack, strings.Trim(g, `"'`))
				continue
			}
			if low == "end" {
				if len(grpStack) > 0 {
					grpStack = grpStack[:len(grpStack)-1]
				}
				continue
			}
			locs := reMermaidEdgeOp.FindAllStringIndex(stmt, -1)
			if len(locs) == 0 {
				if n, ok := parseMermaidNodeExpr(stmt); ok {
					upsert(n)
				}
				continue
			}
			var prev FlowNode
			var pendingOp string
			pos := 0
			emitSeg := func(chunk string, hasPrev bool) {
				var edgeLbl string
				if hasPrev && strings.HasPrefix(chunk, "|") {
					if end := strings.IndexByte(chunk[1:], '|'); end >= 0 {
						edgeLbl, chunk = strings.TrimSpace(chunk[1:end+1]), strings.TrimSpace(chunk[end+2:])
					}
				}
				if cur, ok := parseMermaidNodeExpr(chunk); ok {
					upsert(cur)
					if hasPrev && prev.ID != "" {
						style, inline := parseMermaidOp(pendingOp)
						pm.edges = append(pm.edges, FlowEdge{From: prev.ID, To: cur.ID, Label: cmp.Or(edgeLbl, inline), Style: style})
					}
					prev = cur
				}
			}
			for li, loc := range locs {
				emitSeg(strings.TrimSpace(stmt[pos:loc[0]]), li > 0)
				pendingOp, pos = stmt[loc[0]:loc[1]], loc[1]
			}
			emitSeg(strings.TrimSpace(stmt[pos:]), true)
		}
	}
	if len(pm.nodes) == 0 {
		return nil, errors.New("chart.mermaid: no nodes parsed from flowchart")
	}
	return pm, nil
}

func parseMermaidOp(op string) (style, inlineLabel string) {
	op = strings.TrimSpace(op)
	for _, spec := range []struct{ pre, suf, style string }{
		{"-.", ".->", "dashed"}, {"==", "==>", "thick"}, {"--", "-->", "solid"},
	} {
		if strings.HasPrefix(op, spec.pre) {
			if strings.HasSuffix(op, spec.suf) && len(op) > len(spec.pre)+len(spec.suf) {
				return spec.style, strings.Trim(strings.TrimSpace(op[len(spec.pre):len(op)-len(spec.suf)]), `"' `)
			}
			return spec.style, ""
		}
	}
	return "solid", ""
}

func parseMermaidNodeExpr(expr string) (FlowNode, bool) {
	expr = strings.TrimSpace(expr)
	if ci := strings.Index(expr, ":::"); ci > 0 {
		expr = strings.TrimSpace(expr[:ci])
	}
	if expr == "" {
		return FlowNode{}, false
	}
	delimIdx := strings.IndexAny(expr, "[({")
	if delimIdx < 0 {
		id := strings.Trim(expr, `"' `)
		return FlowNode{ID: id, Label: id, Shape: "rounded"}, id != ""
	}
	id, rest := strings.TrimSpace(expr[:delimIdx]), strings.TrimSpace(expr[delimIdx:])
	if id == "" {
		return FlowNode{}, false
	}
	shape, inner := "rounded", rest
	for _, p := range []struct{ o, c, s string }{
		{"([", "])", "pill"}, {"((", "))", "circle"}, {"[[", "]]", "rect"},
		{"[", "]", "rect"}, {"{", "}", "diamond"}, {"(", ")", "rounded"},
	} {
		if strings.HasPrefix(rest, p.o) && strings.HasSuffix(rest, p.c) && len(rest) >= len(p.o)+len(p.c) {
			shape, inner = p.s, rest[len(p.o):len(rest)-len(p.c)]
			break
		}
	}
	inner = strings.NewReplacer("<br/>", "\n", "<br />", "\n", "<br>", "\n", `\n`, "\n").Replace(strings.Trim(strings.TrimSpace(inner), `"'`))
	lbl, sub := inner, ""
	if nl := strings.IndexByte(inner, '\n'); nl >= 0 {
		lbl, sub = strings.TrimSpace(inner[:nl]), strings.TrimSpace(strings.ReplaceAll(inner[nl+1:], "\n", " · "))
	}
	return FlowNode{ID: id, Label: cmp.Or(lbl, id), Sub: sub, Shape: shape}, true
}
