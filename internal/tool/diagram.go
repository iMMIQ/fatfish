package tool

import (
	"bytes"
	"errors"
	"fmt"
	"image"
	"image/color"
	"image/draw"
	"image/png"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// TreeNode defines a hierarchical node for org charts, family trees, or mind maps.
type TreeNode struct {
	Label    string
	Sub      string
	Children []*TreeNode
}

// FlowNode defines one node in a flowchart / architecture / relationship diagram.
type FlowNode struct {
	ID    string
	Label string
	Sub   string
	Shape string // "rect", "rounded", "diamond", "pill", "circle"
	Group string // optional subgraph container title
}

// FlowEdge defines a directed connection between two FlowNodes.
type FlowEdge struct {
	From  string
	To    string
	Label string
	Style string // "solid", "dashed", "thick"
}

// TimelineEvent defines one milestone on a vertical timeline diagram.
type TimelineEvent struct {
	Date  string
	Title string
	Desc  string
}

// DiagramStats summarizes rendered structural diagram elements for LLM feedback.
type DiagramStats struct {
	Nodes     int
	Edges     int
	Events    int
	Depth     int
	Truncated bool
}

var diagramGroupTints = []struct {
	fill   color.RGBA
	border color.RGBA
	text   color.RGBA
}{
	{fill: color.RGBA{239, 246, 255, 255}, border: color.RGBA{147, 197, 253, 255}, text: color.RGBA{30, 64, 175, 255}},
	{fill: color.RGBA{236, 253, 245, 255}, border: color.RGBA{110, 231, 183, 255}, text: color.RGBA{6, 95, 70, 255}},
	{fill: color.RGBA{255, 251, 235, 255}, border: color.RGBA{252, 211, 77, 255}, text: color.RGBA{146, 64, 14, 255}},
	{fill: color.RGBA{245, 243, 255, 255}, border: color.RGBA{196, 181, 253, 255}, text: color.RGBA{91, 33, 182, 255}},
}

// --- Tree / Org Chart Renderer ---

type laidTreeNode struct {
	labelLines []string
	subLines   []string
	depth      int
	branchIdx  int // top-level branch color index
	w, h       int
	subtreeW   int
	subtreeH   int
	cx, y      int
	stackVert  bool // true when >=5 pure-leaf children are stacked vertically for mobile readability
	children   []*laidTreeNode
}

// RenderTreeWithStats renders a clean top-down hierarchical org chart / family tree / mind map PNG.
func (c *ChartRenderer) RenderTreeWithStats(title, subtitle string, root *TreeNode) ([]byte, DiagramStats, error) {
	var stats DiagramStats
	if root == nil || strings.TrimSpace(root.Label) == "" {
		return nil, stats, errors.New("chart.tree: root node with non-empty label is required")
	}

	title = c.sanitizeText(title)
	subtitle = c.sanitizeText(subtitle)

	titleFace, err := c.newFace(23)
	if err != nil {
		return nil, stats, err
	}
	defer titleFace.Close()
	subFace, err := c.newFace(13)
	if err != nil {
		return nil, stats, err
	}
	defer subFace.Close()
	nodeFace, err := c.newFace(14.5)
	if err != nil {
		return nil, stats, err
	}
	defer nodeFace.Close()
	nodeSubFace, err := c.newFace(12)
	if err != nil {
		return nil, stats, err
	}
	defer nodeSubFace.Close()

	const (
		maxTreeNodes = 64
		maxTreeDepth = 6
		gapX         = 22
		gapY         = 46
		vertGapY     = 14
		vertIndentX  = 24
	)

	nodeCount := 0
	var build func(n *TreeNode, depth, branchIdx int) *laidTreeNode
	build = func(n *TreeNode, depth, branchIdx int) *laidTreeNode {
		if n == nil || depth >= maxTreeDepth || nodeCount >= maxTreeNodes {
			if n != nil {
				stats.Truncated = true
			}
			return nil
		}
		nodeCount++
		if depth+1 > stats.Depth {
			stats.Depth = depth + 1
		}

		lbl := c.sanitizeText(n.Label)
		if lbl == "" {
			lbl = "(未命名)"
		}
		sub := c.sanitizeText(n.Sub)

		maxBoxW := 220
		minBoxW := 136
		if depth == 0 {
			maxBoxW = 300
			minBoxW = 180
		}
		// Measure ideal width before wrapping.
		naturalW := textWidth(nodeFace, lbl) + 32
		if sub != "" {
			if sw := textWidth(nodeSubFace, sub) + 32; sw > naturalW {
				naturalW = sw
			}
		}
		boxW := naturalW
		if boxW < minBoxW {
			boxW = minBoxW
		}
		if boxW > maxBoxW {
			boxW = maxBoxW
		}

		lblLines, lTrunc := wrapTextToWidthTracked(nodeFace, lbl, boxW-26, 2)
		if lTrunc {
			stats.Truncated = true
		}
		if len(lblLines) == 0 {
			lblLines = []string{lbl}
		}
		var subLines []string
		if sub != "" {
			var sTrunc bool
			subLines, sTrunc = wrapTextToWidthTracked(nodeSubFace, sub, boxW-26, 3)
			if sTrunc {
				stats.Truncated = true
			}
		}

		// Tighten boxW if wrapped lines are shorter than maxBoxW.
		actualMaxTxt := 0
		for _, ln := range lblLines {
			if tw := textWidth(nodeFace, ln); tw > actualMaxTxt {
				actualMaxTxt = tw
			}
		}
		for _, ln := range subLines {
			if tw := textWidth(nodeSubFace, ln); tw > actualMaxTxt {
				actualMaxTxt = tw
			}
		}
		if actualMaxTxt+30 < boxW {
			boxW = maxIntChart(minBoxW, actualMaxTxt+30)
		}

		boxH := 16 + len(lblLines)*21
		if len(subLines) > 0 {
			boxH += 5 + len(subLines)*17
		}
		boxH += 12
		if depth == 0 && boxH < 54 {
			boxH = 54
		}

		ln := &laidTreeNode{
			labelLines: lblLines,
			subLines:   subLines,
			depth:      depth,
			branchIdx:  branchIdx,
			w:          boxW,
			h:          boxH,
		}
		for ci, ch := range n.Children {
			bIdx := branchIdx
			if depth == 0 {
				bIdx = ci
			}
			if built := build(ch, depth+1, bIdx); built != nil {
				ln.children = append(ln.children, built)
			}
		}
		return ln
	}

	laidRoot := build(root, 0, 0)
	if laidRoot == nil {
		return nil, stats, errors.New("chart.tree: empty tree")
	}
	stats.Nodes = nodeCount
	stats.Edges = maxIntChart(0, nodeCount-1)

	// Decide vertical stacking for wide pure-leaf fanouts (>= 5 leaves) to keep aspect ratio mobile-friendly.
	var measure func(n *laidTreeNode)
	measure = func(n *laidTreeNode) {
		if len(n.children) == 0 {
			n.subtreeW = n.w
			n.subtreeH = n.h
			return
		}
		allLeaves := true
		for _, ch := range n.children {
			measure(ch)
			if len(ch.children) > 0 {
				allLeaves = false
			}
		}
		if allLeaves && len(n.children) >= 5 {
			n.stackVert = true
			maxChildW := 0
			totalH := 0
			for i, ch := range n.children {
				if ch.w > maxChildW {
					maxChildW = ch.w
				}
				totalH += ch.h
				if i > 0 {
					totalH += vertGapY
				}
			}
			n.subtreeW = maxIntChart(n.w, maxChildW+vertIndentX)
			n.subtreeH = n.h + 22 + totalH
			return
		}
		sumW := 0
		maxChildH := 0
		for i, ch := range n.children {
			sumW += ch.subtreeW
			if i > 0 {
				sumW += gapX
			}
			if ch.subtreeH > maxChildH {
				maxChildH = ch.subtreeH
			}
		}
		n.subtreeW = maxIntChart(n.w, sumW)
		n.subtreeH = n.h + gapY + maxChildH
	}
	measure(laidRoot)

	const outerPad = 32
	headerH := 68
	if subtitle != "" {
		headerH = 92
	}
	if title == "" {
		headerH = 0
	}

	contentW := laidRoot.subtreeW
	W := maxIntChart(880, contentW+outerPad*2)
	if W > 2200 {
		W = 2200
	}
	topOffset := outerPad
	if headerH > 0 {
		topOffset = outerPad + headerH + 26
	}
	H := topOffset + laidRoot.subtreeH + outerPad + 12
	if H > 3400 {
		H = 3400
		stats.Truncated = true
	}

	// Place nodes top-down, centered horizontally inside canvas.
	startX := (W - laidRoot.subtreeW) / 2
	var place func(n *laidTreeNode, leftX, topY int)
	place = func(n *laidTreeNode, leftX, topY int) {
		n.cx = leftX + n.subtreeW/2
		n.y = topY
		if len(n.children) == 0 {
			return
		}
		if n.stackVert {
			curY := topY + n.h + 22
			boxLeft := leftX + vertIndentX
			for _, ch := range n.children {
				ch.cx = boxLeft + ch.w/2
				ch.y = curY
				curY += ch.h + vertGapY
			}
			return
		}
		totalChildW := 0
		for i, ch := range n.children {
			totalChildW += ch.subtreeW
			if i > 0 {
				totalChildW += gapX
			}
		}
		curX := n.cx - totalChildW/2
		childY := topY + n.h + gapY
		for _, ch := range n.children {
			place(ch, curX, childY)
			curX += ch.subtreeW + gapX
		}
	}
	place(laidRoot, startX, topOffset)

	bgCol := color.RGBA{248, 250, 252, 255}
	headerBg := color.RGBA{15, 23, 42, 255}
	accentCol := color.RGBA{37, 99, 235, 255}
	connCol := color.RGBA{148, 163, 184, 255}
	cardBg := color.RGBA{255, 255, 255, 255}
	borderCol := color.RGBA{203, 213, 225, 255}
	textDark := color.RGBA{15, 23, 42, 255}
	textMuted := color.RGBA{100, 116, 139, 255}
	textWhite := color.RGBA{255, 255, 255, 255}
	textSubWhite := color.RGBA{203, 213, 225, 255}

	img := image.NewRGBA(image.Rect(0, 0, W, H))
	draw.Draw(img, img.Bounds(), &image.Uniform{bgCol}, image.Point{}, draw.Src)

	if headerH > 0 {
		fillRoundedRectAA(img, float64(outerPad), float64(outerPad), float64(W-outerPad), float64(outerPad+headerH), 10, headerBg)
		fillRect(img, outerPad+6, outerPad+headerH-4, W-outerPad-6, outerPad+headerH-1, accentCol)
		tLines := wrapTextToWidth(titleFace, title, W-outerPad*2-36, 1)
		if len(tLines) > 0 {
			drawTextSemiBold(img, titleFace, tLines[0], outerPad+20, outerPad+39, textWhite)
		}
		if subtitle != "" {
			sLines := wrapTextToWidth(subFace, subtitle, W-outerPad*2-36, 1)
			if len(sLines) > 0 {
				drawText(img, subFace, sLines[0], outerPad+20, outerPad+67, textSubWhite)
			}
		}
	}

	// 1. Draw connectors first (underneath nodes).
	var drawConnectors func(n *laidTreeNode)
	drawConnectors = func(n *laidTreeNode) {
		if len(n.children) == 0 {
			return
		}
		if n.stackVert {
			spineX := float64(n.cx - n.subtreeW/2 + vertIndentX/2)
			topConnY := float64(n.y + n.h)
			lastCh := n.children[len(n.children)-1]
			botConnY := float64(lastCh.y + lastCh.h/2)
			drawThickLineAA(img, float64(n.cx), topConnY, float64(n.cx), topConnY+10, 2.0, connCol)
			drawThickLineAA(img, float64(n.cx), topConnY+10, spineX, topConnY+10, 2.0, connCol)
			drawThickLineAA(img, spineX, topConnY+10, spineX, botConnY, 2.0, connCol)
			for _, ch := range n.children {
				cy := float64(ch.y + ch.h/2)
				drawThickLineAA(img, spineX, cy, float64(ch.cx-ch.w/2), cy, 2.0, connCol)
			}
			return
		}
		parentBotY := float64(n.y + n.h)
		midY := parentBotY + float64(gapY)*0.5
		drawThickLineAA(img, float64(n.cx), parentBotY, float64(n.cx), midY, 2.0, connCol)
		firstX := float64(n.children[0].cx)
		lastX := float64(n.children[len(n.children)-1].cx)
		if len(n.children) > 1 {
			drawThickLineAA(img, firstX, midY, lastX, midY, 2.0, connCol)
		}
		for _, ch := range n.children {
			drawThickLineAA(img, float64(ch.cx), midY, float64(ch.cx), float64(ch.y), 2.0, connCol)
			drawConnectors(ch)
		}
	}
	drawConnectors(laidRoot)

	// 2. Draw node cards on top.
	var drawNodes func(n *laidTreeNode)
	drawNodes = func(n *laidTreeNode) {
		x0 := float64(n.cx - n.w/2)
		y0 := float64(n.y)
		x1 := float64(n.cx + n.w/2)
		y1 := float64(n.y + n.h)

		fillRoundedRectShadow(img, x0, y0, x1, y1, 9)
		if n.depth == 0 {
			fillRoundedRectAA(img, x0, y0, x1, y1, 9, headerBg)
			drawRoundedRectBorderAA(img, x0, y0, x1, y1, 9, 1.4, accentCol)
		} else {
			col := chartPalette[n.branchIdx%len(chartPalette)]
			fillRoundedRectAA(img, x0, y0, x1, y1, 9, cardBg)
			drawRoundedRectBorderAA(img, x0, y0, x1, y1, 9, 1.3, borderCol)
			// Top color accent strip for depth 1, left accent strip for depth >= 2.
			if n.depth == 1 {
				fillRect(img, int(x0)+6, int(y0), int(x1)-6, int(y0)+4, col)
			} else {
				fillRect(img, int(x0), int(y0)+6, int(x0)+4, int(y1)-6, col)
			}
		}

		lblCol := textDark
		subCol := textMuted
		if n.depth == 0 {
			lblCol = textWhite
			subCol = textSubWhite
		}

		curY := n.y + 24
		for _, ln := range n.labelLines {
			tw := textWidth(nodeFace, ln)
			drawTextSemiBold(img, nodeFace, ln, n.cx-tw/2, curY, lblCol)
			curY += 21
		}
		if len(n.subLines) > 0 {
			curY += 2
			for _, ln := range n.subLines {
				tw := textWidth(nodeSubFace, ln)
				drawText(img, nodeSubFace, ln, n.cx-tw/2, curY, subCol)
				curY += 17
			}
		}

		for _, ch := range n.children {
			drawNodes(ch)
		}
	}
	drawNodes(laidRoot)

	var out bytes.Buffer
	if err := png.Encode(&out, img); err != nil {
		return nil, stats, err
	}
	return out.Bytes(), stats, nil
}

// --- Flowchart / Architecture / Relationship Diagram Renderer ---

type laidFlowNode struct {
	node       FlowNode
	labelLines []string
	subLines   []string
	layer      int
	order      int
	w, h       int
	cx, cy     int
}

// RenderFlowWithStats renders a directed flowchart / architecture / relationship graph PNG
// with topological layering, barycenter crossing reduction, subgraph groups, distinct node shapes,
// curved anti-aliased arrows, and pill edge labels.
func (c *ChartRenderer) RenderFlowWithStats(title, subtitle, direction string, nodes []FlowNode, edges []FlowEdge) ([]byte, DiagramStats, error) {
	var stats DiagramStats

	// Auto-populate any nodes referenced only in edges.
	nodeMap := make(map[string]int, len(nodes))
	cleanNodes := make([]FlowNode, 0, len(nodes))
	for _, n := range nodes {
		id := strings.TrimSpace(n.ID)
		if id == "" {
			continue
		}
		if _, exists := nodeMap[id]; exists {
			continue
		}
		if strings.TrimSpace(n.Label) == "" {
			n.Label = id
		}
		if n.Shape == "" {
			n.Shape = "rounded"
		}
		nodeMap[id] = len(cleanNodes)
		cleanNodes = append(cleanNodes, n)
	}
	cleanEdges := make([]FlowEdge, 0, len(edges))
	for _, e := range edges {
		from := strings.TrimSpace(e.From)
		to := strings.TrimSpace(e.To)
		if from == "" || to == "" {
			continue
		}
		if _, ok := nodeMap[from]; !ok {
			nodeMap[from] = len(cleanNodes)
			cleanNodes = append(cleanNodes, FlowNode{ID: from, Label: from, Shape: "rounded"})
		}
		if _, ok := nodeMap[to]; !ok {
			nodeMap[to] = len(cleanNodes)
			cleanNodes = append(cleanNodes, FlowNode{ID: to, Label: to, Shape: "rounded"})
		}
		if e.Style == "" {
			e.Style = "solid"
		}
		cleanEdges = append(cleanEdges, e)
	}
	if len(cleanNodes) == 0 {
		return nil, stats, errors.New("chart.flow: at least one node or edge is required")
	}
	const maxFlowNodes = 48
	if len(cleanNodes) > maxFlowNodes {
		cleanNodes = cleanNodes[:maxFlowNodes]
		stats.Truncated = true
		// Filter edges to surviving nodes.
		valid := make(map[string]bool, len(cleanNodes))
		for _, n := range cleanNodes {
			valid[n.ID] = true
		}
		filtered := cleanEdges[:0]
		for _, e := range cleanEdges {
			if valid[e.From] && valid[e.To] {
				filtered = append(filtered, e)
			}
		}
		cleanEdges = filtered
		nodeMap = make(map[string]int, len(cleanNodes))
		for i, n := range cleanNodes {
			nodeMap[n.ID] = i
		}
	}

	dir := strings.ToUpper(strings.TrimSpace(direction))
	isLR := dir == "LR" || dir == "RL"
	reverseDir := dir == "RL" || dir == "BT"

	title = c.sanitizeText(title)
	subtitle = c.sanitizeText(subtitle)

	titleFace, err := c.newFace(23)
	if err != nil {
		return nil, stats, err
	}
	defer titleFace.Close()
	subFace, err := c.newFace(13)
	if err != nil {
		return nil, stats, err
	}
	defer subFace.Close()
	nodeFace, err := c.newFace(14)
	if err != nil {
		return nil, stats, err
	}
	defer nodeFace.Close()
	smallFace, err := c.newFace(12)
	if err != nil {
		return nil, stats, err
	}
	defer smallFace.Close()

	N := len(cleanNodes)
	laid := make([]*laidFlowNode, N)
	for i, n := range cleanNodes {
		lbl := c.sanitizeText(n.Label)
		if lbl == "" {
			lbl = n.ID
		}
		sub := c.sanitizeText(n.Sub)
		maxW := 210
		minW := 124
		if n.Shape == "diamond" {
			maxW = 190
			minW = 136
		}
		lblLines, lTrunc := wrapTextToWidthTracked(nodeFace, lbl, maxW-28, 3)
		if lTrunc {
			stats.Truncated = true
		}
		if len(lblLines) == 0 {
			lblLines = []string{lbl}
		}
		var subLines []string
		if sub != "" {
			var sTrunc bool
			subLines, sTrunc = wrapTextToWidthTracked(smallFace, sub, maxW-28, 2)
			if sTrunc {
				stats.Truncated = true
			}
		}
		maxTxt := 0
		for _, ln := range lblLines {
			if tw := textWidth(nodeFace, ln); tw > maxTxt {
				maxTxt = tw
			}
		}
		for _, ln := range subLines {
			if tw := textWidth(smallFace, ln); tw > maxTxt {
				maxTxt = tw
			}
		}
		w := maxIntChart(minW, maxTxt+34)
		h := 18 + len(lblLines)*20
		if len(subLines) > 0 {
			h += 4 + len(subLines)*16
		}
		h += 12
		if n.Shape == "diamond" {
			w += 44
			h += 28
		} else if n.Shape == "circle" {
			d := maxIntChart(w, h)
			if d < 76 {
				d = 76
			}
			w, h = d, d
		}
		laid[i] = &laidFlowNode{
			node:       n,
			labelLines: lblLines,
			subLines:   subLines,
			w:          w,
			h:          h,
		}
	}

	// Build adjacency for topological layering (with cycle-safe fallback).
	adj := make([][]int, N)
	inDeg := make([]int, N)
	for _, e := range cleanEdges {
		u, v := nodeMap[e.From], nodeMap[e.To]
		if u == v {
			continue
		}
		adj[u] = append(adj[u], v)
		inDeg[v]++
	}
	inDegWork := append([]int(nil), inDeg...)
	visited := make([]bool, N)
	topo := make([]int, 0, N)
	var queue []int
	for i := 0; i < N; i++ {
		if inDegWork[i] == 0 {
			queue = append(queue, i)
		}
	}
	for len(topo) < N {
		if len(queue) == 0 {
			// Cycle detected: pick unvisited node with smallest remaining in-degree.
			best := -1
			for i := 0; i < N; i++ {
				if !visited[i] && (best == -1 || inDegWork[i] < inDegWork[best]) {
					best = i
				}
			}
			queue = append(queue, best)
		}
		u := queue[0]
		queue = queue[1:]
		if visited[u] {
			continue
		}
		visited[u] = true
		topo = append(topo, u)
		for _, v := range adj[u] {
			if visited[v] {
				continue
			}
			inDegWork[v]--
			if inDegWork[v] <= 0 {
				queue = append(queue, v)
			}
		}
	}

	// Longest-path layer assignment along topological order (ignoring back-edges).
	topoPos := make([]int, N)
	for pos, u := range topo {
		topoPos[u] = pos
	}
	maxLayer := 0
	for _, u := range topo {
		for _, v := range adj[u] {
			if topoPos[v] > topoPos[u] {
				if laid[u].layer+1 > laid[v].layer {
					laid[v].layer = laid[u].layer + 1
					if laid[v].layer > maxLayer {
						maxLayer = laid[v].layer
					}
				}
			}
		}
	}
	if reverseDir {
		for i := range laid {
			laid[i].layer = maxLayer - laid[i].layer
		}
	}

	layers := make([][]int, maxLayer+1)
	for i := 0; i < N; i++ {
		layers[laid[i].layer] = append(layers[laid[i].layer], i)
	}
	// Barycenter crossing reduction (2 sweeps: top-down then bottom-up).
	parents := make([][]int, N)
	children := make([][]int, N)
	for _, e := range cleanEdges {
		u, v := nodeMap[e.From], nodeMap[e.To]
		if u != v && laid[v].layer > laid[u].layer {
			children[u] = append(children[u], v)
			parents[v] = append(parents[v], u)
		}
	}
	updateOrders := func() {
		for _, ly := range layers {
			for idx, u := range ly {
				laid[u].order = idx
			}
		}
	}
	updateOrders()
	for pass := 0; pass < 2; pass++ {
		for l := 1; l <= maxLayer; l++ {
			sort.SliceStable(layers[l], func(i, j int) bool {
				return avgOrder(laid, parents[layers[l][i]], laid[layers[l][i]].order) <
					avgOrder(laid, parents[layers[l][j]], laid[layers[l][j]].order)
			})
			updateOrders()
		}
		for l := maxLayer - 1; l >= 0; l-- {
			sort.SliceStable(layers[l], func(i, j int) bool {
				return avgOrder(laid, children[layers[l][i]], laid[layers[l][i]].order) <
					avgOrder(laid, children[layers[l][j]], laid[layers[l][j]].order)
			})
			updateOrders()
		}
	}

	// Compute coordinates.
	const (
		outerPad = 36
		gapPeer  = 42
		gapRank  = 74
	)
	headerH := 68
	if subtitle != "" {
		headerH = 92
	}
	if title == "" {
		headerH = 0
	}

	// Check if any groups exist (needs extra padding around nodes).
	groupSet := make(map[string][]int)
	var groupOrder []string
	for i, ln := range laid {
		g := c.sanitizeText(ln.node.Group)
		if g != "" {
			if _, ok := groupSet[g]; !ok {
				groupOrder = append(groupOrder, g)
			}
			groupSet[g] = append(groupSet[g], i)
		}
	}
	extraGroupPad := 0
	if len(groupOrder) > 0 {
		extraGroupPad = 24
	}

	var graphW, graphH int
	if !isLR {
		// Top-to-Bottom layout.
		rankY := make([]int, len(layers))
		rankH := make([]int, len(layers))
		curY := 0
		maxRowW := 0
		for l, ly := range layers {
			rowW := 0
			mh := 0
			for idx, u := range ly {
				rowW += laid[u].w
				if idx > 0 {
					rowW += gapPeer
				}
				if laid[u].h > mh {
					mh = laid[u].h
				}
			}
			if rowW > maxRowW {
				maxRowW = rowW
			}
			rankY[l] = curY
			rankH[l] = mh
			curY += mh + gapRank
		}
		graphW = maxRowW + extraGroupPad*2
		graphH = maxIntChart(120, curY-gapRank+extraGroupPad*2)

		W := maxIntChart(880, graphW+outerPad*2)
		if W > 2200 {
			W = 2200
		}
		topOff := outerPad + extraGroupPad
		if headerH > 0 {
			topOff = outerPad + headerH + 28 + extraGroupPad
		}
		for l, ly := range layers {
			rowW := 0
			for idx, u := range ly {
				rowW += laid[u].w
				if idx > 0 {
					rowW += gapPeer
				}
			}
			curX := (W - rowW) / 2
			for _, u := range ly {
				laid[u].cx = curX + laid[u].w/2
				laid[u].cy = topOff + rankY[l] + rankH[l]/2
				curX += laid[u].w + gapPeer
			}
		}
		graphW = W - outerPad*2
	} else {
		// Left-to-Right layout.
		rankX := make([]int, len(layers))
		rankW := make([]int, len(layers))
		curX := 0
		maxColH := 0
		for l, ly := range layers {
			colH := 0
			mw := 0
			for idx, u := range ly {
				colH += laid[u].h
				if idx > 0 {
					colH += gapPeer
				}
				if laid[u].w > mw {
					mw = laid[u].w
				}
			}
			if colH > maxColH {
				maxColH = colH
			}
			rankX[l] = curX
			rankW[l] = mw
			curX += mw + gapRank + 16
		}
		graphW = maxIntChart(600, curX-gapRank-16+extraGroupPad*2)
		graphH = maxIntChart(240, maxColH+extraGroupPad*2)

		W := maxIntChart(900, graphW+outerPad*2)
		if W > 2200 {
			W = 2200
		}
		leftOff := (W-graphW)/2 + extraGroupPad
		topOff := outerPad + extraGroupPad
		if headerH > 0 {
			topOff = outerPad + headerH + 28 + extraGroupPad
		}
		for l, ly := range layers {
			colH := 0
			for idx, u := range ly {
				colH += laid[u].h
				if idx > 0 {
					colH += gapPeer
				}
			}
			curY := topOff + (graphH-extraGroupPad*2-colH)/2
			for _, u := range ly {
				laid[u].cx = leftOff + rankX[l] + rankW[l]/2
				laid[u].cy = curY + laid[u].h/2
				curY += laid[u].h + gapPeer
			}
		}
		graphW = W - outerPad*2
	}

	W := graphW + outerPad*2
	H := outerPad + graphH + outerPad + 16
	if headerH > 0 {
		H += headerH + 28
	}
	if H > 3400 {
		H = 3400
		stats.Truncated = true
	}

	bgCol := color.RGBA{248, 250, 252, 255}
	headerBg := color.RGBA{15, 23, 42, 255}
	accentCol := color.RGBA{37, 99, 235, 255}
	edgeCol := color.RGBA{100, 116, 139, 255}
	cardBg := color.RGBA{255, 255, 255, 255}
	borderCol := color.RGBA{148, 163, 184, 255}
	textDark := color.RGBA{15, 23, 42, 255}
	textMuted := color.RGBA{100, 116, 139, 255}
	textWhite := color.RGBA{255, 255, 255, 255}
	textSubWhite := color.RGBA{203, 213, 225, 255}

	img := image.NewRGBA(image.Rect(0, 0, W, H))
	draw.Draw(img, img.Bounds(), &image.Uniform{bgCol}, image.Point{}, draw.Src)

	if headerH > 0 {
		fillRoundedRectAA(img, float64(outerPad), float64(outerPad), float64(W-outerPad), float64(outerPad+headerH), 10, headerBg)
		fillRect(img, outerPad+6, outerPad+headerH-4, W-outerPad-6, outerPad+headerH-1, accentCol)
		tLines := wrapTextToWidth(titleFace, title, W-outerPad*2-36, 1)
		if len(tLines) > 0 {
			drawTextSemiBold(img, titleFace, tLines[0], outerPad+20, outerPad+39, textWhite)
		}
		if subtitle != "" {
			sLines := wrapTextToWidth(subFace, subtitle, W-outerPad*2-36, 1)
			if len(sLines) > 0 {
				drawText(img, subFace, sLines[0], outerPad+20, outerPad+67, textSubWhite)
			}
		}
	}

	// 1. Draw subgraph group containers.
	for gi, gName := range groupOrder {
		members := groupSet[gName]
		minX, minY := math.MaxInt, math.MaxInt
		maxX, maxY := math.MinInt, math.MinInt
		for _, idx := range members {
			n := laid[idx]
			if n.cx-n.w/2 < minX {
				minX = n.cx - n.w/2
			}
			if n.cx+n.w/2 > maxX {
				maxX = n.cx + n.w/2
			}
			if n.cy-n.h/2 < minY {
				minY = n.cy - n.h/2
			}
			if n.cy+n.h/2 > maxY {
				maxY = n.cy + n.h/2
			}
		}
		gx0, gy0 := float64(minX-18), float64(minY-32)
		gx1, gy1 := float64(maxX+18), float64(maxY+16)
		tint := diagramGroupTints[gi%len(diagramGroupTints)]
		fillRoundedRectAA(img, gx0, gy0, gx1, gy1, 12, tint.fill)
		drawRoundedRectBorderAA(img, gx0, gy0, gx1, gy1, 12, 1.5, tint.border)
		drawTextSemiBold(img, smallFace, gName, int(gx0)+12, int(gy0)+20, tint.text)
	}

	// 2. Draw directed edges with smooth Bezier routing + arrowheads, collecting labels to draw on top.
	type edgeLabelDraw struct {
		x, y int
		text string
	}
	var edgeLabels []edgeLabelDraw
	for _, e := range cleanEdges {
		u, v := laid[nodeMap[e.From]], laid[nodeMap[e.To]]
		if u == v {
			continue
		}
		strokeW := 2.0
		dashed := false
		col := edgeCol
		switch e.Style {
		case "thick":
			strokeW = 3.2
			col = accentCol
		case "dashed":
			dashed = true
		}

		var sx, sy, tx, ty, c1x, c1y, c2x, c2y float64
		layerDiff := v.layer - u.layer
		if !isLR {
			if layerDiff > 0 {
				sx, sy = float64(u.cx), float64(u.cy+u.h/2)
				tx, ty = float64(v.cx), float64(v.cy-v.h/2)
				dy := (ty - sy) * 0.45
				c1x, c1y = sx, sy+dy
				c2x, c2y = tx, ty-dy
				if layerDiff > 1 && absInt(u.cx-v.cx) < 40 {
					// Gently bow out to avoid cutting through intermediate nodes.
					bow := float64(maxIntChart(u.w, v.w)/2 + 34)
					c1x += bow
					c2x += bow
				}
			} else if layerDiff == 0 {
				// Same-rank horizontal connection.
				if u.cx < v.cx {
					sx, sy = float64(u.cx+u.w/2), float64(u.cy)
					tx, ty = float64(v.cx-v.w/2), float64(v.cy)
				} else {
					sx, sy = float64(u.cx-u.w/2), float64(u.cy)
					tx, ty = float64(v.cx+v.w/2), float64(v.cy)
				}
				c1x, c1y = (sx+tx)/2, sy-24
				c2x, c2y = (sx+tx)/2, ty-24
			} else {
				// Back-edge (cycle): bow smoothly around the right side.
				sx, sy = float64(u.cx+u.w/2), float64(u.cy)
				tx, ty = float64(v.cx+v.w/2), float64(v.cy)
				bow := math.Max(sx, tx) + 52
				c1x, c1y = bow, sy
				c2x, c2y = bow, ty
			}
		} else {
			if layerDiff > 0 {
				sx, sy = float64(u.cx+u.w/2), float64(u.cy)
				tx, ty = float64(v.cx-v.w/2), float64(v.cy)
				dx := (tx - sx) * 0.45
				c1x, c1y = sx+dx, sy
				c2x, c2y = tx-dx, ty
				if layerDiff > 1 && absInt(u.cy-v.cy) < 30 {
					bow := float64(maxIntChart(u.h, v.h)/2 + 48)
					c1y += bow
					c2y += bow
				}
			} else if layerDiff == 0 {
				if u.cy < v.cy {
					sx, sy = float64(u.cx), float64(u.cy+u.h/2)
					tx, ty = float64(v.cx), float64(v.cy-v.h/2)
				} else {
					sx, sy = float64(u.cx), float64(u.cy-u.h/2)
					tx, ty = float64(v.cx), float64(v.cy+v.h/2)
				}
				c1x, c1y = sx+24, (sy+ty)/2
				c2x, c2y = tx+24, (sy+ty)/2
			} else {
				sx, sy = float64(u.cx), float64(u.cy+u.h/2)
				tx, ty = float64(v.cx), float64(v.cy+v.h/2)
				bow := math.Max(sy, ty) + 46
				c1x, c1y = sx, bow
				c2x, c2y = tx, bow
			}
		}

		// Draw cubic Bezier + arrowhead.
		midX, midY, preTipX, preTipY := drawCubicBezierAA(img, sx, sy, c1x, c1y, c2x, c2y, tx, ty, strokeW, dashed, col)
		drawArrowHeadAA(img, tx, ty, preTipX, preTipY, 9.0, col)

		if lbl := c.sanitizeText(e.Label); lbl != "" {
			edgeLabels = append(edgeLabels, edgeLabelDraw{x: int(math.Round(midX)), y: int(math.Round(midY)), text: lbl})
		}
	}

	// 3. Draw nodes.
	for i, ln := range laid {
		x0 := float64(ln.cx - ln.w/2)
		y0 := float64(ln.cy - ln.h/2)
		x1 := float64(ln.cx + ln.w/2)
		y1 := float64(ln.cy + ln.h/2)

		lblCol := textDark
		subCol := textMuted
		switch ln.node.Shape {
		case "diamond":
			fillDiamondAA(img, float64(ln.cx), float64(ln.cy), float64(ln.w)/2, float64(ln.h)/2,
				color.RGBA{255, 251, 235, 255}, color.RGBA{217, 119, 6, 255})
		case "pill":
			r := float64(ln.h) / 2
			fillRoundedRectShadow(img, x0, y0, x1, y1, r)
			fillRoundedRectAA(img, x0, y0, x1, y1, r, color.RGBA{236, 253, 245, 255})
			drawRoundedRectBorderAA(img, x0, y0, x1, y1, r, 1.8, color.RGBA{5, 150, 105, 255})
		case "circle":
			r := float64(ln.w) / 2
			fillCircleAA(img, float64(ln.cx), float64(ln.cy)+2, r, color.RGBA{203, 213, 225, 255})
			fillCircleAA(img, float64(ln.cx), float64(ln.cy), r, color.RGBA{239, 246, 255, 255})
			drawCircleBorderAA(img, float64(ln.cx), float64(ln.cy), r, 1.8, accentCol)
		case "rect":
			fillRoundedRectShadow(img, x0, y0, x1, y1, 4)
			fillRoundedRectAA(img, x0, y0, x1, y1, 4, cardBg)
			drawRoundedRectBorderAA(img, x0, y0, x1, y1, 4, 1.5, borderCol)
			fillRect(img, int(x0), int(y0)+3, int(x0)+4, int(y1)-3, chartPalette[i%len(chartPalette)])
		default: // "rounded"
			fillRoundedRectShadow(img, x0, y0, x1, y1, 10)
			fillRoundedRectAA(img, x0, y0, x1, y1, 10, cardBg)
			drawRoundedRectBorderAA(img, x0, y0, x1, y1, 10, 1.5, borderCol)
			fillRect(img, int(x0)+8, int(y0), int(x1)-8, int(y0)+4, chartPalette[ln.layer%len(chartPalette)])
		}

		totalTextH := len(ln.labelLines) * 20
		if len(ln.subLines) > 0 {
			totalTextH += 4 + len(ln.subLines)*16
		}
		curY := ln.cy - totalTextH/2 + 15
		for _, textLn := range ln.labelLines {
			tw := textWidth(nodeFace, textLn)
			drawTextSemiBold(img, nodeFace, textLn, ln.cx-tw/2, curY, lblCol)
			curY += 20
		}
		if len(ln.subLines) > 0 {
			curY += 2
			for _, textLn := range ln.subLines {
				tw := textWidth(smallFace, textLn)
				drawText(img, smallFace, textLn, ln.cx-tw/2, curY, subCol)
				curY += 16
			}
		}
	}

	// 4. Draw pill-backed edge labels last so they stay 100% readable.
	for _, el := range edgeLabels {
		tw := textWidth(smallFace, el.text)
		pw := tw + 14
		ph := 22
		px0 := float64(el.x - pw/2)
		py0 := float64(el.y - ph/2)
		fillRoundedRectAA(img, px0, py0, px0+float64(pw), py0+float64(ph), 10, color.RGBA{255, 255, 255, 255})
		drawRoundedRectBorderAA(img, px0, py0, px0+float64(pw), py0+float64(ph), 10, 1.1, color.RGBA{203, 213, 225, 255})
		drawText(img, smallFace, el.text, el.x-tw/2, el.y+4, color.RGBA{51, 65, 85, 255})
	}

	stats.Nodes = len(cleanNodes)
	stats.Edges = len(cleanEdges)
	stats.Depth = maxLayer + 1

	var out bytes.Buffer
	if err := png.Encode(&out, img); err != nil {
		return nil, stats, err
	}
	return out.Bytes(), stats, nil
}

func avgOrder(laid []*laidFlowNode, neighbors []int, fallback int) float64 {
	if len(neighbors) == 0 {
		return float64(fallback)
	}
	sum := 0
	for _, idx := range neighbors {
		sum += laid[idx].order
	}
	return float64(sum) / float64(len(neighbors))
}

// --- Vertical Timeline Renderer ---

// RenderTimelineWithStats renders a clean vertical timeline PNG for event recaps, history, or schedules.
func (c *ChartRenderer) RenderTimelineWithStats(title, subtitle string, events []TimelineEvent) ([]byte, DiagramStats, error) {
	var stats DiagramStats
	if len(events) == 0 {
		return nil, stats, errors.New("chart.timeline: events must be non-empty")
	}
	if len(events) > 20 {
		events = events[:20]
		stats.Truncated = true
	}

	title = c.sanitizeText(title)
	subtitle = c.sanitizeText(subtitle)

	titleFace, err := c.newFace(23)
	if err != nil {
		return nil, stats, err
	}
	defer titleFace.Close()
	subFace, err := c.newFace(13.5)
	if err != nil {
		return nil, stats, err
	}
	defer subFace.Close()
	evTitleFace, err := c.newFace(15.5)
	if err != nil {
		return nil, stats, err
	}
	defer evTitleFace.Close()
	bodyFace, err := c.newFace(13.5)
	if err != nil {
		return nil, stats, err
	}
	defer bodyFace.Close()

	const (
		W         = 900
		outerPad  = 28
		dateColW  = 148
		spineX    = outerPad + dateColW + 24
		cardX0    = spineX + 26
		cardX1    = W - outerPad
		cardInner = 18
		lineH     = 21
	)
	cardTextW := cardX1 - cardX0 - cardInner*2

	type laidEvent struct {
		date       string
		titleLines []string
		descLines  []string
		h          int
	}
	laid := make([]laidEvent, 0, len(events))
	totalH := 0
	for _, ev := range events {
		dt := c.sanitizeText(ev.Date)
		ti := c.sanitizeText(ev.Title)
		de := c.sanitizeText(ev.Desc)
		if ti == "" && de == "" {
			continue
		}
		if ti == "" {
			ti = de
			de = ""
		}
		tLines, tTrunc := wrapTextToWidthTracked(evTitleFace, ti, cardTextW, 2)
		if tTrunc {
			stats.Truncated = true
		}
		var dLines []string
		if de != "" {
			var dTrunc bool
			dLines, dTrunc = wrapTextToWidthTracked(bodyFace, de, cardTextW, 5)
			if dTrunc {
				stats.Truncated = true
			}
		}
		h := 16 + len(tLines)*22
		if len(dLines) > 0 {
			h += 6 + len(dLines)*lineH
		}
		h += 14
		if h < 54 {
			h = 54
		}
		laid = append(laid, laidEvent{date: dt, titleLines: tLines, descLines: dLines, h: h})
		totalH += h + 14
	}
	if len(laid) == 0 {
		return nil, stats, errors.New("chart.timeline: no valid non-empty events")
	}

	headerH := 74
	if subtitle != "" {
		headerH = 98
	}
	H := outerPad + headerH + 22 + totalH + outerPad
	if H > 3400 {
		H = 3400
		stats.Truncated = true
	}

	bgCol := color.RGBA{248, 250, 252, 255}
	headerBg := color.RGBA{15, 23, 42, 255}
	accentCol := color.RGBA{37, 99, 235, 255}
	spineCol := color.RGBA{203, 213, 225, 255}
	cardBg := color.RGBA{255, 255, 255, 255}
	borderCol := color.RGBA{226, 232, 240, 255}
	textDark := color.RGBA{15, 23, 42, 255}
	textBody := color.RGBA{51, 65, 85, 255}
	textWhite := color.RGBA{255, 255, 255, 255}
	textSubWhite := color.RGBA{203, 213, 225, 255}

	img := image.NewRGBA(image.Rect(0, 0, W, H))
	draw.Draw(img, img.Bounds(), &image.Uniform{bgCol}, image.Point{}, draw.Src)

	fillRoundedRectAA(img, float64(outerPad), float64(outerPad), float64(W-outerPad), float64(outerPad+headerH), 10, headerBg)
	fillRect(img, outerPad, outerPad+headerH-4, W-outerPad, outerPad+headerH, accentCol)
	tLines := wrapTextToWidth(titleFace, title, W-outerPad*2-36, 1)
	if len(tLines) > 0 {
		drawTextSemiBold(img, titleFace, tLines[0], outerPad+20, outerPad+42, textWhite)
	}
	if subtitle != "" {
		sLines := wrapTextToWidth(subFace, subtitle, W-outerPad*2-36, 1)
		if len(sLines) > 0 {
			drawText(img, subFace, sLines[0], outerPad+20, outerPad+70, textSubWhite)
		}
	}

	// Precompute visible events & spine vertical span.
	curY := outerPad + headerH + 22
	firstDotY := curY + 26
	lastDotY := firstDotY
	visible := 0
	for _, ev := range laid {
		if curY+ev.h > H-outerPad {
			stats.Truncated = true
			break
		}
		lastDotY = curY + 26
		curY += ev.h + 14
		visible++
	}
	if visible > 1 {
		drawThickLineAA(img, float64(spineX), float64(firstDotY), float64(spineX), float64(lastDotY), 2.5, spineCol)
	}

	curY = outerPad + headerH + 22
	for i := 0; i < visible; i++ {
		ev := laid[i]
		col := chartPalette[i%len(chartPalette)]
		dotY := curY + 26

		// Date pill on left.
		if ev.date != "" {
			dtLines := wrapTextToWidth(subFace, ev.date, dateColW-14, 1)
			if len(dtLines) > 0 {
				tw := textWidth(subFace, dtLines[0])
				pw := tw + 18
				px1 := float64(spineX - 18)
				px0 := px1 - float64(pw)
				fillRoundedRectAA(img, px0, float64(dotY-13), px1, float64(dotY+13), 12, color.RGBA{255, 255, 255, 255})
				drawRoundedRectBorderAA(img, px0, float64(dotY-13), px1, float64(dotY+13), 12, 1.3, col)
				drawTextSemiBold(img, subFace, dtLines[0], int(px0)+9, dotY+5, col)
			}
		}

		// Spine node dot.
		fillCircleAA(img, float64(spineX), float64(dotY), 8.5, color.RGBA{255, 255, 255, 255})
		fillCircleAA(img, float64(spineX), float64(dotY), 6.0, col)

		// Event card on right.
		fillRoundedRectShadow(img, float64(cardX0), float64(curY), float64(cardX1), float64(curY+ev.h), 9)
		fillRoundedRectAA(img, float64(cardX0), float64(curY), float64(cardX1), float64(curY+ev.h), 9, cardBg)
		drawRoundedRectBorderAA(img, float64(cardX0), float64(curY), float64(cardX1), float64(curY+ev.h), 9, 1.2, borderCol)
		fillRect(img, cardX0, curY+8, cardX0+4, curY+ev.h-8, col)

		ty := curY + 28
		for _, ln := range ev.titleLines {
			drawTextSemiBold(img, evTitleFace, ln, cardX0+cardInner, ty, textDark)
			ty += 22
		}
		if len(ev.descLines) > 0 {
			ty += 3
			for _, ln := range ev.descLines {
				drawText(img, bodyFace, ln, cardX0+cardInner, ty, textBody)
				ty += lineH
			}
		}

		curY += ev.h + 14
	}
	stats.Events = visible

	var out bytes.Buffer
	if err := png.Encode(&out, img); err != nil {
		return nil, stats, err
	}
	return out.Bytes(), stats, nil
}

// --- Pure-Go Mermaid Subset Parser (flowchart/graph, pie, timeline) ---

type parsedMermaid struct {
	kind      string // "flow", "pie", "timeline"
	direction string
	title     string
	nodes     []FlowNode
	edges     []FlowEdge
	pieLabels []string
	pieValues []float64
	events    []TimelineEvent
}

var (
	reMermaidPieItem   = regexp.MustCompile(`^\s*"([^"]+)"\s*:\s*([0-9]+(?:\.[0-9]+)?)\s*$`)
	reMermaidEdgeOp    = regexp.MustCompile(`(-->|--->|-\.->|==>|---|--[^>]+-->|-\.[^.]+\.->|==[^=]+==>)`)
	reMermaidPipeLabel = regexp.MustCompile(`^\|([^|]+)\|\s*(.*)$`)
)

// ParseMermaid parses common Mermaid syntax (flowchart/graph, pie, timeline) into native chart models.
func ParseMermaid(src string) (*parsedMermaid, error) {
	rawLines := strings.Split(strings.ReplaceAll(src, "\r\n", "\n"), "\n")
	var lines []string
	for _, ln := range rawLines {
		// Strip %% comments.
		if idx := strings.Index(ln, "%%"); idx >= 0 {
			ln = ln[:idx]
		}
		ln = strings.TrimSpace(ln)
		if ln != "" {
			lines = append(lines, ln)
		}
	}
	if len(lines) == 0 {
		return nil, errors.New("chart.mermaid: empty diagram source")
	}

	// Optional YAML frontmatter title (--- \n title: ... \n ---)
	var frontTitle string
	if lines[0] == "---" {
		endIdx := -1
		for i := 1; i < len(lines); i++ {
			if lines[i] == "---" {
				endIdx = i
				break
			}
			if strings.HasPrefix(strings.ToLower(lines[i]), "title:") {
				frontTitle = strings.Trim(strings.TrimSpace(lines[i][6:]), `"'`)
			}
		}
		if endIdx > 0 {
			lines = lines[endIdx+1:]
		}
	}
	if len(lines) == 0 {
		return nil, errors.New("chart.mermaid: missing diagram header")
	}

	head := lines[0]
	headLow := strings.ToLower(head)
	switch {
	case strings.HasPrefix(headLow, "pie"):
		return parseMermaidPie(lines, frontTitle)
	case strings.HasPrefix(headLow, "timeline"):
		return parseMermaidTimeline(lines, frontTitle)
	case strings.HasPrefix(headLow, "flowchart") || strings.HasPrefix(headLow, "graph"):
		return parseMermaidFlow(lines, frontTitle)
	default:
		return nil, fmt.Errorf("chart.mermaid: unsupported diagram header %q (supported: flowchart/graph TD|LR, pie, timeline)", head)
	}
}

func parseMermaidPie(lines []string, frontTitle string) (*parsedMermaid, error) {
	pm := &parsedMermaid{kind: "pie", title: frontTitle}
	head := lines[0]
	if idx := strings.Index(strings.ToLower(head), "title "); idx >= 0 {
		pm.title = strings.TrimSpace(head[idx+6:])
	}
	for _, ln := range lines[1:] {
		if strings.HasPrefix(strings.ToLower(ln), "title ") {
			pm.title = strings.TrimSpace(ln[6:])
			continue
		}
		m := reMermaidPieItem.FindStringSubmatch(ln)
		if m != nil {
			v, err := strconv.ParseFloat(m[2], 64)
			if err == nil {
				pm.pieLabels = append(pm.pieLabels, m[1])
				pm.pieValues = append(pm.pieValues, v)
			}
		}
	}
	if len(pm.pieValues) == 0 {
		return nil, errors.New("chart.mermaid: pie chart has no valid '\"label\" : value' entries")
	}
	return pm, nil
}

func parseMermaidTimeline(lines []string, frontTitle string) (*parsedMermaid, error) {
	pm := &parsedMermaid{kind: "timeline", title: frontTitle}
	for _, ln := range lines[1:] {
		low := strings.ToLower(ln)
		if strings.HasPrefix(low, "title ") {
			pm.title = strings.TrimSpace(ln[6:])
			continue
		}
		if strings.HasPrefix(low, "section ") {
			continue
		}
		parts := strings.Split(ln, ":")
		if len(parts) >= 2 {
			dt := strings.TrimSpace(parts[0])
			ti := strings.TrimSpace(parts[1])
			desc := ""
			if len(parts) >= 3 {
				desc = strings.TrimSpace(strings.Join(parts[2:], " · "))
			}
			pm.events = append(pm.events, TimelineEvent{Date: dt, Title: ti, Desc: desc})
		}
	}
	if len(pm.events) == 0 {
		return nil, errors.New("chart.mermaid: timeline has no valid 'date : event' entries")
	}
	return pm, nil
}

func parseMermaidFlow(lines []string, frontTitle string) (*parsedMermaid, error) {
	pm := &parsedMermaid{kind: "flow", direction: "TB", title: frontTitle}
	fields := strings.Fields(lines[0])
	if len(fields) >= 2 {
		d := strings.ToUpper(strings.TrimSuffix(fields[1], ";"))
		if d == "TD" || d == "TB" || d == "LR" || d == "RL" || d == "BT" {
			pm.direction = d
		}
	}

	nodeIdx := make(map[string]int)
	upsertNode := func(n FlowNode, curGroup string) {
		if n.ID == "" {
			return
		}
		if curGroup != "" && n.Group == "" {
			n.Group = curGroup
		}
		if idx, ok := nodeIdx[n.ID]; ok {
			// Upgrade bare placeholder with richer label/shape/group if discovered later.
			existing := &pm.nodes[idx]
			if n.Label != "" && (existing.Label == "" || existing.Label == existing.ID) {
				existing.Label = n.Label
			}
			if n.Sub != "" && existing.Sub == "" {
				existing.Sub = n.Sub
			}
			if n.Shape != "" && (existing.Shape == "" || existing.Shape == "rounded") {
				existing.Shape = n.Shape
			}
			if n.Group != "" && existing.Group == "" {
				existing.Group = n.Group
			}
			return
		}
		if n.Label == "" {
			n.Label = n.ID
		}
		if n.Shape == "" {
			n.Shape = "rounded"
		}
		nodeIdx[n.ID] = len(pm.nodes)
		pm.nodes = append(pm.nodes, n)
	}

	var groupStack []string
	curGroup := func() string {
		if len(groupStack) == 0 {
			return ""
		}
		return groupStack[len(groupStack)-1]
	}

	for _, rawLn := range lines[1:] {
		// Split semicolon-separated statements on the same line.
		for _, stmt := range strings.Split(rawLn, ";") {
			stmt = strings.TrimSpace(stmt)
			if stmt == "" {
				continue
			}
			low := strings.ToLower(stmt)
			if strings.HasPrefix(low, "classdef ") || strings.HasPrefix(low, "class ") ||
				strings.HasPrefix(low, "style ") || strings.HasPrefix(low, "linkstyle ") ||
				strings.HasPrefix(low, "click ") || strings.HasPrefix(low, "direction ") {
				continue
			}
			if strings.HasPrefix(low, "subgraph ") {
				g := strings.TrimSpace(stmt[9:])
				// Support `subgraph id [Title]`
				if lb := strings.IndexByte(g, '['); lb >= 0 && strings.HasSuffix(g, "]") {
					g = strings.TrimSpace(g[lb+1 : len(g)-1])
				}
				g = strings.Trim(g, `"'`)
				groupStack = append(groupStack, g)
				continue
			}
			if low == "end" {
				if len(groupStack) > 0 {
					groupStack = groupStack[:len(groupStack)-1]
				}
				continue
			}

			// Tokenize chained edge expressions: A[...] -->|lbl| B{...} --> C
			locs := reMermaidEdgeOp.FindAllStringIndex(stmt, -1)
			if len(locs) == 0 {
				if n, ok := parseMermaidNodeExpr(stmt); ok {
					upsertNode(n, curGroup())
				}
				continue
			}
			var prevNode FlowNode
			var pendingOp string
			pos := 0
			for li, loc := range locs {
				chunk := strings.TrimSpace(stmt[pos:loc[0]])
				edgeLbl := ""
				if li > 0 {
					if pmPipe := reMermaidPipeLabel.FindStringSubmatch(chunk); pmPipe != nil {
						edgeLbl = strings.TrimSpace(pmPipe[1])
						chunk = strings.TrimSpace(pmPipe[2])
					}
				}
				curNode, ok := parseMermaidNodeExpr(chunk)
				if ok {
					upsertNode(curNode, curGroup())
					if li > 0 && prevNode.ID != "" {
						style, inlineLbl := parseMermaidOp(pendingOp)
						if edgeLbl == "" {
							edgeLbl = inlineLbl
						}
						pm.edges = append(pm.edges, FlowEdge{
							From: prevNode.ID, To: curNode.ID, Label: edgeLbl, Style: style,
						})
					}
					prevNode = curNode
				}
				pendingOp = stmt[loc[0]:loc[1]]
				pos = loc[1]
			}
			// Final right-hand side after last operator.
			tail := strings.TrimSpace(stmt[pos:])
			edgeLbl := ""
			if pmPipe := reMermaidPipeLabel.FindStringSubmatch(tail); pmPipe != nil {
				edgeLbl = strings.TrimSpace(pmPipe[1])
				tail = strings.TrimSpace(pmPipe[2])
			}
			if lastNode, ok := parseMermaidNodeExpr(tail); ok {
				upsertNode(lastNode, curGroup())
				if prevNode.ID != "" {
					style, inlineLbl := parseMermaidOp(pendingOp)
					if edgeLbl == "" {
						edgeLbl = inlineLbl
					}
					pm.edges = append(pm.edges, FlowEdge{
						From: prevNode.ID, To: lastNode.ID, Label: edgeLbl, Style: style,
					})
				}
			}
		}
	}

	if len(pm.nodes) == 0 {
		return nil, errors.New("chart.mermaid: no nodes parsed from flowchart")
	}
	return pm, nil
}

func parseMermaidOp(op string) (style string, inlineLabel string) {
	op = strings.TrimSpace(op)
	switch {
	case strings.HasPrefix(op, "-.") && strings.HasSuffix(op, ".->") && len(op) > 5:
		mid := strings.TrimSpace(op[2 : len(op)-3])
		return "dashed", strings.Trim(mid, `"' `)
	case strings.HasPrefix(op, "-.->"):
		return "dashed", ""
	case strings.HasPrefix(op, "==") && strings.HasSuffix(op, "==>") && len(op) > 5:
		mid := strings.TrimSpace(op[2 : len(op)-3])
		return "thick", strings.Trim(mid, `"' `)
	case strings.HasPrefix(op, "==>"):
		return "thick", ""
	case strings.HasPrefix(op, "--") && strings.HasSuffix(op, "-->") && len(op) > 5:
		mid := strings.TrimSpace(op[2 : len(op)-3])
		return "solid", strings.Trim(mid, `"' `)
	default:
		return "solid", ""
	}
}

func parseMermaidNodeExpr(expr string) (FlowNode, bool) {
	expr = strings.TrimSpace(expr)
	if expr == "" {
		return FlowNode{}, false
	}
	// Strip optional Mermaid :::className suffix.
	if ci := strings.Index(expr, ":::"); ci > 0 {
		expr = strings.TrimSpace(expr[:ci])
	}

	// Find first shape delimiter: [, (, {
	delimIdx := strings.IndexAny(expr, "[({")
	if delimIdx < 0 {
		id := strings.Trim(expr, `"' `)
		if id == "" {
			return FlowNode{}, false
		}
		return FlowNode{ID: id, Label: id, Shape: "rounded"}, true
	}
	id := strings.TrimSpace(expr[:delimIdx])
	rest := strings.TrimSpace(expr[delimIdx:])
	if id == "" {
		return FlowNode{}, false
	}

	shape := "rounded"
	inner := rest
	switch {
	case strings.HasPrefix(rest, "([") && strings.HasSuffix(rest, "])"):
		shape = "pill"
		inner = rest[2 : len(rest)-2]
	case strings.HasPrefix(rest, "((") && strings.HasSuffix(rest, "))"):
		shape = "circle"
		inner = rest[2 : len(rest)-2]
	case strings.HasPrefix(rest, "[[") && strings.HasSuffix(rest, "]]"):
		shape = "rect"
		inner = rest[2 : len(rest)-2]
	case strings.HasPrefix(rest, "[") && strings.HasSuffix(rest, "]"):
		shape = "rect"
		inner = rest[1 : len(rest)-1]
	case strings.HasPrefix(rest, "{") && strings.HasSuffix(rest, "}"):
		shape = "diamond"
		inner = rest[1 : len(rest)-1]
	case strings.HasPrefix(rest, "(") && strings.HasSuffix(rest, ")"):
		shape = "rounded"
		inner = rest[1 : len(rest)-1]
	}

	inner = strings.TrimSpace(inner)
	inner = strings.Trim(inner, `"'`)
	inner = strings.ReplaceAll(inner, "<br/>", "\n")
	inner = strings.ReplaceAll(inner, "<br />", "\n")
	inner = strings.ReplaceAll(inner, "<br>", "\n")
	inner = strings.ReplaceAll(inner, `\n`, "\n")

	lbl := inner
	sub := ""
	if nl := strings.IndexByte(inner, '\n'); nl >= 0 {
		lbl = strings.TrimSpace(inner[:nl])
		sub = strings.TrimSpace(strings.ReplaceAll(inner[nl+1:], "\n", " · "))
	}
	if lbl == "" {
		lbl = id
	}
	return FlowNode{ID: id, Label: lbl, Sub: sub, Shape: shape}, true
}

// --- Anti-aliased 2D Geometry Primitives ---

// roundedRectSDF returns signed distance from point (px, py) to rounded rectangle [x0,x1]x[y0,y1] with radius r.
func roundedRectSDF(px, py, x0, y0, x1, y1, r float64) float64 {
	cx := (x0 + x1) * 0.5
	cy := (y0 + y1) * 0.5
	hx := (x1 - x0) * 0.5
	hy := (y1 - y0) * 0.5
	if r > hx {
		r = hx
	}
	if r > hy {
		r = hy
	}
	qx := math.Abs(px-cx) - (hx - r)
	qy := math.Abs(py-cy) - (hy - r)
	outside := math.Hypot(math.Max(qx, 0), math.Max(qy, 0))
	inside := math.Min(math.Max(qx, qy), 0)
	return outside + inside - r
}

func fillRoundedRectAA(img *image.RGBA, x0, y0, x1, y1, r float64, col color.RGBA) {
	b := img.Bounds()
	minX := maxIntChart(b.Min.X, int(math.Floor(x0-1)))
	maxX := minIntChart(b.Max.X-1, int(math.Ceil(x1+1)))
	minY := maxIntChart(b.Min.Y, int(math.Floor(y0-1)))
	maxY := minIntChart(b.Max.Y-1, int(math.Ceil(y1+1)))
	for y := minY; y <= maxY; y++ {
		for x := minX; x <= maxX; x++ {
			d := roundedRectSDF(float64(x), float64(y), x0, y0, x1, y1, r)
			alpha := 0.5 - d
			if alpha > 0 {
				if alpha > 1 {
					alpha = 1
				}
				blendPixel(img, x, y, col, alpha)
			}
		}
	}
}

func drawRoundedRectBorderAA(img *image.RGBA, x0, y0, x1, y1, r, strokeW float64, col color.RGBA) {
	b := img.Bounds()
	pad := math.Ceil(strokeW + 1.5)
	minX := maxIntChart(b.Min.X, int(math.Floor(x0-pad)))
	maxX := minIntChart(b.Max.X-1, int(math.Ceil(x1+pad)))
	minY := maxIntChart(b.Min.Y, int(math.Floor(y0-pad)))
	maxY := minIntChart(b.Max.Y-1, int(math.Ceil(y1+pad)))
	halfW := strokeW * 0.5
	for y := minY; y <= maxY; y++ {
		for x := minX; x <= maxX; x++ {
			d := math.Abs(roundedRectSDF(float64(x), float64(y), x0, y0, x1, y1, r))
			alpha := halfW + 0.5 - d
			if alpha > 0 {
				if alpha > 1 {
					alpha = 1
				}
				blendPixel(img, x, y, col, alpha)
			}
		}
	}
}

func fillRoundedRectShadow(img *image.RGBA, x0, y0, x1, y1, r float64) {
	b := img.Bounds()
	sx0, sy0, sx1, sy1 := x0+1, y0+3, x1+1, y1+3
	minX := maxIntChart(b.Min.X, int(math.Floor(sx0-2)))
	maxX := minIntChart(b.Max.X-1, int(math.Ceil(sx1+2)))
	minY := maxIntChart(b.Min.Y, int(math.Floor(sy0-2)))
	maxY := minIntChart(b.Max.Y-1, int(math.Ceil(sy1+2)))
	shadowCol := color.RGBA{15, 23, 42, 255}
	for y := minY; y <= maxY; y++ {
		for x := minX; x <= maxX; x++ {
			d := roundedRectSDF(float64(x), float64(y), sx0, sy0, sx1, sy1, r)
			if d < 2.0 {
				alpha := (2.0 - d) / 2.5
				if alpha > 1 {
					alpha = 1
				}
				blendPixel(img, x, y, shadowCol, alpha*0.09)
			}
		}
	}
}

func drawCircleBorderAA(img *image.RGBA, cx, cy, r, strokeW float64, col color.RGBA) {
	b := img.Bounds()
	pad := r + strokeW + 2
	minX := maxIntChart(b.Min.X, int(math.Floor(cx-pad)))
	maxX := minIntChart(b.Max.X-1, int(math.Ceil(cx+pad)))
	minY := maxIntChart(b.Min.Y, int(math.Floor(cy-pad)))
	maxY := minIntChart(b.Max.Y-1, int(math.Ceil(cy+pad)))
	halfW := strokeW * 0.5
	for y := minY; y <= maxY; y++ {
		dy := float64(y) - cy
		for x := minX; x <= maxX; x++ {
			dx := float64(x) - cx
			d := math.Abs(math.Hypot(dx, dy) - r)
			alpha := halfW + 0.5 - d
			if alpha > 0 {
				if alpha > 1 {
					alpha = 1
				}
				blendPixel(img, x, y, col, alpha)
			}
		}
	}
}

func fillDiamondAA(img *image.RGBA, cx, cy, hw, hh float64, fill, border color.RGBA) {
	if hw <= 0 || hh <= 0 {
		return
	}
	b := img.Bounds()
	minX := maxIntChart(b.Min.X, int(math.Floor(cx-hw-2)))
	maxX := minIntChart(b.Max.X-1, int(math.Ceil(cx+hw+2)))
	minY := maxIntChart(b.Min.Y, int(math.Floor(cy-hh-2)))
	maxY := minIntChart(b.Max.Y-1, int(math.Ceil(cy+hh+2)))
	normScale := math.Hypot(1.0/hw, 1.0/hh)
	for y := minY; y <= maxY; y++ {
		dy := math.Abs(float64(y) - cy)
		for x := minX; x <= maxX; x++ {
			dx := math.Abs(float64(x) - cx)
			// Approximate signed pixel distance to diamond boundary.
			sd := (dx/hw + dy/hh - 1.0) / normScale
			if sd < 0.5 {
				alpha := 0.5 - sd
				if alpha > 1 {
					alpha = 1
				}
				blendPixel(img, x, y, fill, alpha)
			}
			bd := math.Abs(sd)
			bAlpha := 1.2 - bd
			if bAlpha > 0 {
				if bAlpha > 1 {
					bAlpha = 1
				}
				blendPixel(img, x, y, border, bAlpha)
			}
		}
	}
}

func drawCubicBezierAA(img *image.RGBA, x0, y0, c1x, c1y, c2x, c2y, x1, y1, width float64, dashed bool, col color.RGBA) (midX, midY, preTipX, preTipY float64) {
	const steps = 28
	eval := func(t float64) (float64, float64) {
		u := 1 - t
		tt := t * t
		uu := u * u
		uuu := uu * u
		ttt := tt * t
		x := uuu*x0 + 3*uu*t*c1x + 3*u*tt*c2x + ttt*x1
		y := uuu*y0 + 3*uu*t*c1y + 3*u*tt*c2y + ttt*y1
		return x, y
	}
	midX, midY = eval(0.5)
	preTipX, preTipY = eval(0.92)
	px, py := x0, y0
	for i := 1; i <= steps; i++ {
		t := float64(i) / float64(steps)
		nx, ny := eval(t)
		if !dashed || i%2 == 1 {
			drawThickLineAA(img, px, py, nx, ny, width, col)
		}
		px, py = nx, ny
	}
	return midX, midY, preTipX, preTipY
}

func drawArrowHeadAA(img *image.RGBA, tipX, tipY, fromX, fromY, size float64, col color.RGBA) {
	dx := tipX - fromX
	dy := tipY - fromY
	l := math.Hypot(dx, dy)
	if l < 1e-6 {
		return
	}
	ux, uy := dx/l, dy/l
	px, py := -uy, ux // perpendicular
	bx := tipX - ux*size
	by := tipY - uy*size
	halfBase := size * 0.48
	p1x, p1y := bx+px*halfBase, by+py*halfBase
	p2x, p2y := bx-px*halfBase, by-py*halfBase

	// Rasterize filled triangle with anti-aliased edges.
	b := img.Bounds()
	minX := maxIntChart(b.Min.X, int(math.Floor(math.Min(tipX, math.Min(p1x, p2x))-1)))
	maxX := minIntChart(b.Max.X-1, int(math.Ceil(math.Max(tipX, math.Max(p1x, p2x))+1)))
	minY := maxIntChart(b.Min.Y, int(math.Floor(math.Min(tipY, math.Min(p1y, p2y))-1)))
	maxY := minIntChart(b.Max.Y-1, int(math.Ceil(math.Max(tipY, math.Max(p1y, p2y))+1)))

	edgeDist := func(ax, ay, bx, by, x, y float64) float64 {
		ex, ey := bx-ax, by-ay
		el := math.Hypot(ex, ey)
		if el < 1e-6 {
			return 0
		}
		return ((x-ax)*ey - (y-ay)*ex) / el
	}
	// Ensure consistent winding sign using centroid.
	cx := (tipX + p1x + p2x) / 3
	cy := (tipY + p1y + p2y) / 3
	s0 := 1.0
	if edgeDist(tipX, tipY, p1x, p1y, cx, cy) < 0 {
		s0 = -1.0
	}
	for y := minY; y <= maxY; y++ {
		for x := minX; x <= maxX; x++ {
			fx, fy := float64(x), float64(y)
			d1 := s0 * edgeDist(tipX, tipY, p1x, p1y, fx, fy)
			d2 := s0 * edgeDist(p1x, p1y, p2x, p2y, fx, fy)
			d3 := s0 * edgeDist(p2x, p2y, tipX, tipY, fx, fy)
			dMin := math.Min(d1, math.Min(d2, d3))
			alpha := dMin + 0.5
			if alpha > 0 {
				if alpha > 1 {
					alpha = 1
				}
				blendPixel(img, x, y, col, alpha)
			}
		}
	}
}
