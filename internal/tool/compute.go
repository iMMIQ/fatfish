package tool

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"

	starjson "go.starlark.net/lib/json"
	starmath "go.starlark.net/lib/math"
	startime "go.starlark.net/lib/time"
	"go.starlark.net/starlark"
	"go.starlark.net/starlarkstruct"
	"go.starlark.net/syntax"

	"github.com/iMMIQ/fatfish/internal/model"
)

const (
	maxStarlarkRepeatMul = 10000
	maxStarlarkRangeLen  = 20000
	maxStarlarkOutputLen = 64 << 10 // 64 KiB
	maxChartsPerCompute  = 4
	maxStarConvertDepth  = 64
)

// ErrStarlarkOOMBlocked is returned by the AST pre-validator when a script attempts an OOM DoS pattern.
var ErrStarlarkOOMBlocked = errors.New("compute: blocked unsafe allocation pattern in Starlark AST")

type ComputeArgs struct {
	Code string `json:"code" jsonschema:"required,description=Starlark script to execute (top-level for/if allowed; NO f-strings/import/class/try—use % or +). Preloaded: math, json, time, stats, finance, chart. Chart signatures: chart.line/bar/scatter/compare(title, labels, data); chart.pie(title, labels, values); chart.kline(title, candles=[[label,o,h,l,c,vol?],...], subtitle='') OR chart.kline(title, labels=[...], open=[...], high=[...], low=[...], close=[...], volume=[...], subtitle=''); chart.table(title, headers=[...], rows=[[...]], subtitle='', highlight_col=-1); chart.card(title, sections=[{'heading':'...','items':['...']}], subtitle='', footer=''); chart.tree/org(title, root={'label':'...','sub':'...','children':[...]}, subtitle=''); chart.flow(title, nodes=[{'id':'A','label':'...','shape':'rect|rounded|diamond|pill|circle','group':'...'}], edges=[['A','B','label']], direction='TB|LR', subtitle=''); chart.mermaid(code='''graph TD\nA[...]-->B{...}''', title='', subtitle=''); chart.timeline(title, events=[{'date':'...','title':'...','desc':'...'}], subtitle=''). Use print() for text output."`
}

type ComputeTool struct {
	renderer *ChartRenderer
	maxSteps uint64
	timeout  time.Duration
}

func NewComputeTool(fontPath string, maxSteps int, timeoutSec int) *ComputeTool {
	return &ComputeTool{
		renderer: NewChartRenderer(fontPath),
		maxSteps: uint64(cmp.Or(maxSteps, 500000)),
		timeout:  time.Duration(cmp.Or(timeoutSec, 3)) * time.Second,
	}
}

func (t *ComputeTool) Renderer() *ChartRenderer { return t.renderer }
func (t *ComputeTool) Name() string             { return "compute" }
func (t *ComputeTool) ReadOnly() bool           { return true }
func (t *ComputeTool) Description() string {
	return "Execute pure-Go Starlark calculations with preloaded math, json, time, stats, finance, and chart PNG renderers: data charts (line/bar/pie/scatter/kline/compare), comparison tables & guide cards (table/card), and structural diagrams (tree/org for org charts & family trees, flow & mermaid for flowcharts/architecture/relationship graphs, timeline for chronological recaps)."
}

var computeFileOpts = &syntax.FileOptions{Set: true, While: true, TopLevelControl: true, GlobalReassign: true}

// ValidateStarlarkAST inspects the parsed AST before execution to block single-step & exponential OOM DoS
// such as `[0] * 100000000`, `n = 10**8; [0] * n`, `"a" * n`, `range(100000000)`, `x *= n`, or
// loop self-doubling `x = x + x` / `x += x`.
func ValidateStarlarkAST(src string) (*syntax.File, error) {
	file, err := computeFileOpts.Parse("compute.star", src, 0)
	if err != nil {
		return nil, fmt.Errorf("compute: syntax error: %w", err)
	}
	seqVars, seqRepeatVars := make(map[string]bool), make(map[string]int64)
	var blockErr error

	checkSeqMul := func(seqExpr, countExpr syntax.Expr) bool {
		if !isSequenceExpr(seqExpr, seqVars) {
			return true
		}
		val, ok := evalConstInt(countExpr)
		baseMul := estimateSeqMultiplier(seqExpr, seqVars, seqRepeatVars)
		if !ok || val > maxStarlarkRepeatMul || val < 0 || (baseMul > 1 && val > maxStarlarkRepeatMul/baseMul) {
			blockErr = fmt.Errorf("%w: sequence multiplication requires small constant <= %d", ErrStarlarkOOMBlocked, maxStarlarkRepeatMul)
			return false
		}
		return true
	}

	var walkStmt func(n syntax.Node, inLoop bool)
	walkLoop := func(hdr syntax.Expr, body []syntax.Stmt, inLoop bool) bool {
		walkStmt(hdr, inLoop)
		for _, st := range body {
			walkStmt(st, true)
		}
		return false
	}
	walkStmt = func(n syntax.Node, inLoop bool) {
		if blockErr != nil || n == nil {
			return
		}
		syntax.Walk(n, func(cur syntax.Node) bool {
			if blockErr != nil || cur == nil {
				return false
			}
			switch x := cur.(type) {
			case *syntax.ForStmt:
				return walkLoop(x.X, x.Body, inLoop)
			case *syntax.WhileStmt:
				return walkLoop(x.Cond, x.Body, inLoop)
			case *syntax.AssignStmt:
				if lhsID, ok := x.LHS.(*syntax.Ident); ok {
					if isSequenceExpr(x.RHS, seqVars) {
						seqVars[lhsID.Name] = true
						if mult := estimateSeqMultiplier(x.RHS, seqVars, seqRepeatVars); mult > 1 {
							seqRepeatVars[lhsID.Name] = mult
						}
					}
					if inLoop && isSelfDoublingAssign(x, lhsID.Name) {
						blockErr = fmt.Errorf("%w: self-doubling %s inside loop", ErrStarlarkOOMBlocked, lhsID.Name)
						return false
					}
				}
				if x.Op == syntax.STAR_EQ {
					val, ok := evalConstInt(x.RHS)
					lhsID, isID := x.LHS.(*syntax.Ident)
					if (ok && val > maxStarlarkRepeatMul) || (!ok && ((isID && seqVars[lhsID.Name]) || inLoop)) {
						blockErr = fmt.Errorf("%w: unsafe augmented multiplication (*=)", ErrStarlarkOOMBlocked)
						return false
					}
				}
			case *syntax.BinaryExpr:
				if x.Op == syntax.STAR && (!checkSeqMul(x.X, x.Y) || !checkSeqMul(x.Y, x.X)) {
					return false
				}
			case *syntax.CallExpr:
				if fn, ok := x.Fn.(*syntax.Ident); ok && fn.Name == "range" {
					for _, arg := range x.Args {
						if val, ok := evalConstInt(arg); ok && (val > maxStarlarkRangeLen || val < -maxStarlarkRangeLen) {
							blockErr = fmt.Errorf("%w: range(%d) exceeds %d", ErrStarlarkOOMBlocked, val, maxStarlarkRangeLen)
							return false
						}
					}
				}
			}
			return true
		})
	}
	for _, st := range file.Stmts {
		walkStmt(st, false)
	}
	return file, blockErr
}

func isSelfDoublingAssign(x *syntax.AssignStmt, name string) bool {
	if x.Op == syntax.PLUS_EQ {
		rhs, ok := x.RHS.(*syntax.Ident)
		return ok && rhs.Name == name
	}
	if bin, ok := x.RHS.(*syntax.BinaryExpr); x.Op == syntax.EQ && ok && bin.Op == syntax.PLUS {
		lx, okL := bin.X.(*syntax.Ident)
		ry, okR := bin.Y.(*syntax.Ident)
		return okL && okR && lx.Name == name && ry.Name == name
	}
	return false
}

func isSequenceExpr(e syntax.Expr, seqVars map[string]bool) bool {
	switch x := e.(type) {
	case *syntax.ListExpr, *syntax.TupleExpr, *syntax.Comprehension:
		return true
	case *syntax.Literal:
		return x.Token == syntax.STRING
	case *syntax.Ident:
		return seqVars[x.Name]
	case *syntax.ParenExpr:
		return isSequenceExpr(x.X, seqVars)
	case *syntax.BinaryExpr:
		return (x.Op == syntax.STAR || x.Op == syntax.PLUS) && (isSequenceExpr(x.X, seqVars) || isSequenceExpr(x.Y, seqVars))
	}
	return false
}

func estimateSeqMultiplier(e syntax.Expr, seqVars map[string]bool, seqRepeatVars map[string]int64) int64 {
	mulPair := func(seqExpr, countExpr syntax.Expr) (int64, bool) {
		if !isSequenceExpr(seqExpr, seqVars) {
			return 0, false
		}
		base := estimateSeqMultiplier(seqExpr, seqVars, seqRepeatVars)
		val, ok := evalConstInt(countExpr)
		if !ok || val <= 0 || base > maxStarlarkRepeatMul/val {
			return maxStarlarkRepeatMul + 1, true
		}
		return base * val, true
	}
	switch x := e.(type) {
	case *syntax.ParenExpr:
		return estimateSeqMultiplier(x.X, seqVars, seqRepeatVars)
	case *syntax.Ident:
		return max(seqRepeatVars[x.Name], 1)
	case *syntax.BinaryExpr:
		if x.Op == syntax.STAR {
			if m, ok := mulPair(x.X, x.Y); ok {
				return m
			}
			if m, ok := mulPair(x.Y, x.X); ok {
				return m
			}
		} else if x.Op == syntax.PLUS {
			return min(estimateSeqMultiplier(x.X, seqVars, seqRepeatVars)+estimateSeqMultiplier(x.Y, seqVars, seqRepeatVars), maxStarlarkRepeatMul+1)
		}
	}
	return 1
}

func evalConstInt(e syntax.Expr) (int64, bool) {
	switch x := e.(type) {
	case *syntax.Literal:
		if x.Token == syntax.INT {
			v, ok := x.Value.(int64)
			return v, ok
		}
	case *syntax.ParenExpr:
		return evalConstInt(x.X)
	case *syntax.UnaryExpr:
		if v, ok := evalConstInt(x.X); ok {
			if x.Op == syntax.MINUS {
				v = -v
			}
			return v, true
		}
	case *syntax.BinaryExpr:
		l, lok := evalConstInt(x.X)
		r, rok := evalConstInt(x.Y)
		if lok && rok {
			switch x.Op {
			case syntax.PLUS:
				return l + r, true
			case syntax.MINUS:
				return l - r, true
			case syntax.STAR:
				return l * r, true
			case syntax.LTLT:
				if r >= 0 && r < 60 {
					return l << uint(r), true
				}
				return math.MaxInt64, true
			}
		}
	}
	return 0, false
}

func (t *ComputeTool) Execute(ctx context.Context, _ ToolContext, args ComputeArgs) (ToolResult, error) {
	file, err := ValidateStarlarkAST(args.Code)
	if err != nil {
		return ToolResult{}, err
	}
	pl, err := initPrelude()
	if err != nil {
		return ToolResult{}, err
	}

	var outBuf strings.Builder
	var charts []model.DirectMedia
	var chartSummaries []string
	chartMod, err := t.chartModule(pl.makeChart, &charts, &chartSummaries)
	if err != nil {
		return ToolResult{}, err
	}
	thread := &starlark.Thread{
		Name: "fatfish-compute",
		Print: func(_ *starlark.Thread, msg string) {
			if outBuf.Len() < maxStarlarkOutputLen {
				outBuf.WriteString(msg)
				outBuf.WriteByte('\n')
			}
		},
	}
	thread.SetMaxExecutionSteps(t.maxSteps)

	runCtx, cancel := context.WithTimeout(ctx, t.timeout)
	defer cancel()
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-runCtx.Done():
			thread.Cancel("execution timeout exceeded")
		case <-done:
		}
	}()

	predeclared := starlark.StringDict{
		"math": starmath.Module, "json": starjson.Module, "time": startime.Module,
		"stats": pl.stats, "finance": pl.finance, "chart": chartMod,
		"range": starlark.NewBuiltin("range", slSafeRange), "round": pl.round, "sum": pl.sum,
	}
	prog, err := starlark.FileProgram(file, predeclared.Has)
	if err != nil {
		return ToolResult{}, fmt.Errorf("compute: compile error: %w", err)
	}
	globals, err := prog.Init(thread, predeclared)
	if err != nil {
		return ToolResult{}, fmt.Errorf("compute: runtime error: %w", err)
	}

	output := strings.TrimSpace(outBuf.String())
	if output == "" {
		switch {
		case globals["result"] != nil:
			output = globals["result"].String()
		case len(chartSummaries) > 0:
			output = fmt.Sprintf("Generated %d chart image(s): %s", len(charts), strings.Join(chartSummaries, "; "))
		default:
			output = "(executed successfully, no printed output)"
		}
	} else {
		for _, s := range chartSummaries {
			if !strings.Contains(output, s) {
				output += "\n" + s
			}
		}
	}
	if len(output) > maxStarlarkOutputLen {
		output = output[:maxStarlarkOutputLen] + "\n...(truncated)"
	}
	return ToolResult{TextForLLM: output, DirectMedia: charts}, nil
}

// --- Safe runtime range wrapper & erfc builtin ---

func slSafeRange(thread *starlark.Thread, _ *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
	var a, b, step int64 = 0, 0, 1
	if err := starlark.UnpackPositionalArgs("range", args, kwargs, 1, &a, &b, &step); err != nil {
		return nil, err
	}
	start, stop := a, b
	if len(args) == 1 {
		start, stop = 0, a
	}
	if step == 0 {
		return nil, errors.New("range: step argument must not be zero")
	}
	var count int64
	if step > 0 && stop > start {
		count = (stop-start-1)/step + 1
	} else if step < 0 && stop < start {
		count = (start-stop-1)/(-step) + 1
	}
	if count > maxStarlarkRangeLen {
		return nil, fmt.Errorf("%w: runtime range length %d exceeds %d", ErrStarlarkOOMBlocked, count, maxStarlarkRangeLen)
	}
	return starlark.Universe["range"].(*starlark.Builtin).CallInternal(thread, args, kwargs)
}

func slErfc(_ *starlark.Thread, _ *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
	var xVal starlark.Value
	if err := starlark.UnpackPositionalArgs("_erfc", args, kwargs, 1, &xVal); err != nil {
		return nil, err
	}
	x, ok := starlark.AsFloat(xVal)
	if !ok {
		return nil, fmt.Errorf("expected number, got %s", xVal.Type())
	}
	return starlark.Float(math.Erfc(x)), nil
}

// --- Starlark -> Go value converter & centralized chart renderer bridge ---

func iterItems(v starlark.Iterable) []starlark.Value {
	it := v.Iterate()
	defer it.Done()
	var out []starlark.Value
	var item starlark.Value
	for it.Next(&item) {
		out = append(out, item)
	}
	return out
}

func starToGo(v starlark.Value) (any, error) { return starToGoDepth(v, 0) }

func starToGoDepth(v starlark.Value, depth int) (any, error) {
	if v == nil || v == starlark.None {
		return nil, nil
	}
	if depth > maxStarConvertDepth {
		return nil, errors.New("value nesting too deep")
	}
	switch x := v.(type) {
	case starlark.Bool:
		return bool(x), nil
	case starlark.Int:
		if i, ok := x.Int64(); ok {
			return i, nil
		}
		return x.BigInt(), nil
	case starlark.Float:
		return float64(x), nil
	case starlark.String:
		return string(x), nil
	case *starlark.Dict:
		m := make(map[string]any, x.Len())
		for _, kv := range x.Items() {
			val, err := starToGoDepth(kv[1], depth+1)
			if err != nil {
				return nil, err
			}
			ks := kv[0].String()
			if s, ok := kv[0].(starlark.String); ok {
				ks = string(s)
			}
			m[ks] = val
		}
		return m, nil
	case starlark.Iterable:
		items := iterItems(x)
		out := make([]any, len(items))
		var err error
		for i, item := range items {
			if out[i], err = starToGoDepth(item, depth+1); err != nil {
				return nil, err
			}
		}
		return out, nil
	default:
		return v.String(), nil
	}
}

type chartPayload struct {
	Title, Subtitle, Footer, Direction, Code string
	HighlightCol                             int
	Labels, Headers                          []string
	Values                                   []float64
	Series                                   []Series
	Candles                                  []Candle
	Rows                                     [][]string
	Sections                                 []CardSection
	Root                                     *TreeNode
	Nodes                                    []FlowNode
	Edges                                    []FlowEdge
	Events                                   []TimelineEvent
}

func withTruncWarn(receipt string, truncated bool, msg string) string {
	if truncated {
		return receipt + " [WARNING: " + msg + "]"
	}
	return receipt
}

func (t *ComputeTool) chartModule(makeChart starlark.Callable, charts *[]model.DirectMedia, summaries *[]string) (starlark.Value, error) {
	renderFn := starlark.NewBuiltin("_render_chart", func(_ *starlark.Thread, _ *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
		if len(*charts) >= maxChartsPerCompute {
			return nil, fmt.Errorf("chart: maximum of %d charts per compute call exceeded", maxChartsPerCompute)
		}
		var kind string
		var payloadVal starlark.Value
		if err := starlark.UnpackPositionalArgs("_render_chart", args, kwargs, 2, &kind, &payloadVal); err != nil {
			return nil, err
		}
		goVal, err := starToGo(payloadVal)
		if err != nil {
			return nil, err
		}
		rawJSON, err := json.Marshal(goVal)
		if err != nil {
			return nil, fmt.Errorf("chart.%s: invalid data: %w", kind, err)
		}
		var p chartPayload
		if err := json.Unmarshal(rawJSON, &p); err != nil {
			return nil, fmt.Errorf("chart.%s: invalid payload: %w", kind, err)
		}
		pngBytes, filename, caption, receipt, err := t.dispatchRender(kind, p)
		if err != nil {
			return nil, err
		}
		*charts = append(*charts, model.DirectMedia{Data: pngBytes, MimeType: "image/png", Filename: filename, Caption: caption})
		if summaries != nil {
			*summaries = append(*summaries, receipt)
		}
		return starlark.String(receipt), nil
	})
	mod, err := starlark.Call(&starlark.Thread{Name: "fatfish-chart-bind"}, makeChart, starlark.Tuple{renderFn}, nil)
	if err != nil {
		return nil, fmt.Errorf("compute: init chart module: %w", err)
	}
	mod.Freeze()
	return mod, nil
}

func (t *ComputeTool) dispatchRender(kind string, p chartPayload) (pngBytes []byte, filename, caption, receipt string, err error) {
	prefix, filePrefix, flowFile, tlWarn := "", "", "flow.png", "some events or text were truncated"
	if kind == "mermaid" {
		pm, perr := ParseMermaid(p.Code)
		if perr != nil {
			return nil, "", "", "", perr
		}
		p.Title = cmp.Or(strings.TrimSpace(p.Title), pm.title)
		prefix, filePrefix, flowFile, tlWarn = "mermaid ", "mermaid_", "mermaid.png", "some events were truncated"
		switch pm.kind {
		case "pie":
			kind, p.Labels, p.Values = "pie", pm.pieLabels, pm.pieValues
		case "timeline":
			kind, p.Events = "timeline", pm.events
		default:
			kind, p.Direction, p.Nodes, p.Edges = "flow", pm.direction, pm.nodes, pm.edges
		}
	}
	caption = p.Title
	var rs RenderStats
	var ds DiagramStats
	switch kind {
	case "line", "bar", "scatter", "compare":
		if kind == "compare" {
			pngBytes, err = t.renderer.RenderCompare(p.Title, p.Labels, p.Series)
		} else {
			pngBytes, err = t.renderer.RenderLineOrBar(kind, p.Title, p.Labels, p.Series)
		}
		filename, receipt = kind+".png", fmt.Sprintf("rendered %s chart (%d bytes, %d series)", kind, len(pngBytes), len(p.Series))
	case "pie":
		pngBytes, err = t.renderer.RenderPie(p.Title, p.Labels, p.Values)
		filename, receipt = filePrefix+"pie.png", fmt.Sprintf("rendered %spie chart (%d bytes, %d slices)", prefix, len(pngBytes), len(p.Values))
	case "kline":
		pngBytes, err = t.renderer.RenderKlineWithSubtitle(p.Title, p.Subtitle, p.Candles)
		filename, receipt = "kline.png", fmt.Sprintf("rendered kline chart (%d bytes, %d candles)", len(pngBytes), len(p.Candles))
	case "table":
		pngBytes, rs, err = t.renderer.RenderTableWithStats(p.Title, p.Subtitle, p.Headers, p.Rows, p.HighlightCol)
		filename, receipt = "table.png", withTruncWarn(fmt.Sprintf("rendered comparison table (%d bytes, %d cols x %d rows)", len(pngBytes), rs.Cols, rs.Rows), rs.Truncated, "truncated to fit max table limits")
	case "card":
		pngBytes, rs, err = t.renderer.RenderCardWithStats(p.Title, p.Subtitle, p.Sections, p.Footer)
		filename, receipt = "card.png", withTruncWarn(fmt.Sprintf("rendered guide card (%d bytes, %d sections, %d items)", len(pngBytes), rs.Sections, rs.Items), rs.Truncated, "some text or sections were truncated")
	case "tree":
		pngBytes, ds, err = t.renderer.RenderTreeWithStats(p.Title, p.Subtitle, p.Root)
		filename, receipt = "tree.png", withTruncWarn(fmt.Sprintf("rendered org/tree diagram (%d bytes, %d nodes, depth %d)", len(pngBytes), ds.Nodes, ds.Depth), ds.Truncated, "some nodes or text were truncated")
	case "flow":
		pngBytes, ds, err = t.renderer.RenderFlowWithStats(p.Title, p.Subtitle, p.Direction, p.Nodes, p.Edges)
		filename, receipt = flowFile, withTruncWarn(fmt.Sprintf("rendered %sflow diagram (%d bytes, %d nodes, %d edges)", prefix, len(pngBytes), ds.Nodes, ds.Edges), ds.Truncated, "some nodes or text were truncated")
	case "timeline":
		pngBytes, ds, err = t.renderer.RenderTimelineWithStats(p.Title, p.Subtitle, p.Events)
		filename, receipt = filePrefix+"timeline.png", withTruncWarn(fmt.Sprintf("rendered %stimeline (%d bytes, %d events)", prefix, len(pngBytes), ds.Events), ds.Truncated, tlWarn)
	default:
		return nil, "", "", "", fmt.Errorf("chart: unknown render kind %q", kind)
	}
	return pngBytes, filename, caption, receipt, err
}

// --- Shared Go numeric helpers referenced by internal/tool/finance.go ---

func meanSlice(xs []float64) float64 {
	var s float64
	for _, x := range xs {
		s += x
	}
	return s / float64(len(xs))
}

func sampleStdev(xs []float64) float64 {
	if len(xs) < 2 {
		return 0
	}
	m := meanSlice(xs)
	var sum float64
	for _, x := range xs {
		d := x - m
		sum += d * d
	}
	return math.Sqrt(sum / float64(len(xs)-1))
}

func calcWilderRSI(prices []float64, period int) float64 {
	if len(prices) <= period || period <= 0 {
		return math.NaN()
	}
	var avgGain, avgLoss float64
	for i := 1; i < len(prices); i++ {
		diff := prices[i] - prices[i-1]
		gain, loss := max(diff, 0.0), max(-diff, 0.0)
		if i <= period {
			avgGain, avgLoss = avgGain+gain, avgLoss+loss
			if i == period {
				avgGain, avgLoss = avgGain/float64(period), avgLoss/float64(period)
			}
		} else {
			avgGain = (avgGain*float64(period-1) + gain) / float64(period)
			avgLoss = (avgLoss*float64(period-1) + loss) / float64(period)
		}
	}
	if avgLoss == 0 {
		return 100.0
	}
	return 100.0 - 100.0/(1.0+avgGain/avgLoss)
}

// --- Preloaded frozen Starlark prelude (stats, finance, round, sum, chart normalizers) ---

type compiledPrelude struct {
	stats, finance *starlarkstruct.Module
	round, sum     starlark.Value
	makeChart      starlark.Callable
}

var initPrelude = sync.OnceValues(func() (compiledPrelude, error) {
	pre := starlark.StringDict{
		"math": starmath.Module, "time": startime.Module,
		"module": starlark.NewBuiltin("module", starlarkstruct.MakeModule),
		"range":  starlark.NewBuiltin("range", slSafeRange),
		"_erfc":  starlark.NewBuiltin("_erfc", slErfc),
	}
	globals, err := starlark.ExecFileOptions(computeFileOpts, &starlark.Thread{Name: "fatfish-prelude"}, "prelude.star", computePrelude, pre)
	if err != nil {
		return compiledPrelude{}, fmt.Errorf("compute: init prelude: %w", err)
	}
	return compiledPrelude{
		stats:     globals["stats"].(*starlarkstruct.Module),
		finance:   globals["finance"].(*starlarkstruct.Module),
		round:     globals["_round"],
		sum:       globals["_sum"],
		makeChart: globals["_make_chart"].(starlark.Callable),
	}, nil
})

const computePrelude = `
_INF, _SQRT2, _SQRT2PI = float("inf"), math.sqrt(2.0), math.sqrt(2.0 * math.pi)
def _bad(x): return x == None or x != x or x == _INF or x == -_INF
def _cdf(x): return 0.5 * _erfc(-x / _SQRT2)
def _s(v): return "" if v == None else (v if type(v) == "string" else str(v))
def _at(seq, i): return _s(seq[i]) if len(seq) > i else ""
def _first(*vals): return ([v for v in vals if v != None] + [None])[0]
def _pick(d, keys): return ([d[k] for k in keys if k in d and d[k] != None] + [None])[0]
def _ps(d, keys): return _s(_pick(d, keys))
def _pos_fill(args, defaults): return [args[i] if i < len(args) else defaults[i] for i in range(len(defaults))]
def _num(x, msg="expected number"):
    if type(x) not in ("int", "float"): fail(msg)
    return float(x)
def _nums(xs, min_len=0, msg="numeric list required"):
    if type(xs) in ("string", "dict"): fail(msg)
    out = [_num(x, msg) for x in xs]
    if len(out) < min_len: fail(msg)
    return out
def _opt(x, d, pos=False):
    v = float(x) if type(x) in ("int", "float") else float(d)
    return float(d) if (pos and v <= 0) else v
def _pos_int(v, msg, lo=1):
    if type(v) != "int" or v < lo: fail(msg)
def _sum(xs, start=0):
    t = _num(start)
    for x in xs: t += _num(x)
    return t
def _round(x, ndigits=0):
    if type(ndigits) != "int": fail("round: ndigits must be int")
    p = math.pow(10.0, ndigits)
    return math.round(_num(x) * p) / p

# stats module
def _pct(xs, p):
    cp = sorted(xs)
    if p <= 0: return cp[0]
    if p >= 100: return cp[-1]
    pos = (p / 100.0) * (len(cp) - 1)
    lo, hi = int(math.floor(pos)), int(math.ceil(pos))
    return cp[lo] if lo == hi else cp[lo] + (cp[hi] - cp[lo]) * (pos - lo)
def _sd(xs):
    m = _sum(xs) / len(xs)
    return math.sqrt(_sum([(x - m) * (x - m) for x in xs]) / (len(xs) - 1))
def _xy(xs, ys, name):
    msg = name + ": equal-length numeric lists (>=2) required"
    a, b = _nums(xs, 2, msg), _nums(ys, 2, msg)
    if len(a) != len(b): fail(msg)
    mx, my = _sum(a) / len(a), _sum(b) / len(b)
    dx, dy = [x - mx for x in a], [y - my for y in b]
    return mx, my, _sum([dx[i] * dy[i] for i in range(len(a))]), _sum([x * x for x in dx]), _sum([y * y for y in dy])
def _mean(xs):
    a = _nums(xs, 1, "stats.mean: non-empty numeric list required")
    return _sum(a) / len(a)
def _median(xs): return _pct(_nums(xs, 1, "stats.median: non-empty numeric list required"), 50.0)
def _stdev(xs): return _sd(_nums(xs, 2, "stats.stdev: >=2 numbers required"))
def _percentile(xs, p): return _pct(_nums(xs, 1, "stats.percentile: non-empty numeric list required"), _num(p))
def _corr(xs, ys):
    _, _, cov, dx2, dy2 = _xy(xs, ys, "stats.corr")
    den = math.sqrt(dx2 * dy2)
    return 0.0 if den == 0 else cov / den
def _linreg(xs, ys):
    mx, my, cov, vx, _ = _xy(xs, ys, "stats.linreg")
    slope = cov / vx if vx != 0 else 0.0
    return {"slope": slope, "intercept": my - slope * mx}

# finance module
def _ema_list(xs, win):
    k, out = 2.0 / (win + 1), [xs[0]]
    for i in range(1, len(xs)): out.append(xs[i] * k + out[-1] * (1.0 - k))
    return out
def _solve_rate(cfs, times, name):
    if not (any([c > 0 for c in cfs]) and any([c < 0 for c in cfs])):
        fail(name + ": cashflows must contain at least one positive and one negative value")
    def ev(r):
        npv, dnpv = 0.0, 0.0
        for i in range(len(cfs)):
            cf, t = cfs[i], times[i]
            den = math.pow(1.0 + r, t)
            if _bad(den) or den == 0: return None, None
            npv += cf / den
            if t != 0:
                d = den * (1.0 + r)
                if _bad(d) or d == 0: return None, None
                dnpv -= t * cf / d
        return npv, dnpv
    for r in [0.1, 0.0, 0.5, -0.3]:
        for _ in range(80):
            npv, dnpv = ev(r)
            if _bad(npv): break
            if abs(npv) < 1e-8: return r
            if _bad(dnpv) or abs(dnpv) < 1e-12: break
            nxt = r - max(-1.0, min(1.0, npv / dnpv))
            r = -0.999 if nxt <= -0.9999 else (1000.0 if nxt > 1000.0 else nxt)
    grid = [-0.99, -0.9, -0.7, -0.5, -0.2, 0.0, 0.1, 0.3, 0.8, 2.0, 5.0, 20.0, 100.0]
    for i in range(len(grid) - 1):
        lo, hi = grid[i], grid[i + 1]
        flo, fhi = ev(lo)[0], ev(hi)[0]
        if _bad(flo) or _bad(fhi): continue
        if flo == 0: return lo
        if fhi == 0: return hi
        if (flo < 0) != (fhi < 0):
            for _ in range(120):
                mid = 0.5 * (lo + hi)
                fm = ev(mid)[0]
                if _bad(fm): break
                if abs(fm) < 1e-8 or (hi - lo) < 1e-10: return mid
                if (flo < 0) == (fm < 0): lo, flo = mid, fm
                else: hi = mid
            return 0.5 * (lo + hi)
    fail(name + ": failed to converge on a valid rate")
def _pmt(rate, nper, pv):
    r, n, p = _num(rate), _num(nper), _num(pv)
    if n <= 0: fail("finance.pmt: nper must be > 0")
    if r == 0: return -p / n
    f = math.pow(1.0 + r, n)
    return -p * r * f / (f - 1.0)
def _npv(rate, cfs):
    r, c = _num(rate), _nums(cfs, 0, "finance.npv: numeric cashflows required")
    return _sum([c[i] / math.pow(1.0 + r, i) for i in range(len(c))])
def _irr(cfs):
    c = _nums(cfs, 2, "finance.irr: >=2 cashflows required")
    return _solve_rate(c, [float(i) for i in range(len(c))], "finance.irr")
def _xirr(cfs, dates):
    c = _nums(cfs, 2, "finance.xirr: >=2 cashflows required")
    if type(dates) not in ("list", "tuple") or len(dates) != len(c):
        fail("finance.xirr: dates list must match cashflows length (YYYY-MM-DD)")
    parsed = [time.parse_time(_s(d).strip(), "2006-01-02") for d in dates]
    return _solve_rate(c, [(d - parsed[0]).hours / (24.0 * 365.0) for d in parsed], "finance.xirr")
def _cagr(start, end, years):
    s, e, y = _num(start), _num(end), _num(years)
    if s <= 0 or e <= 0 or y <= 0: fail("finance.cagr: start, end, and years must be > 0")
    return math.pow(e / s, 1.0 / y) - 1.0
def _drawdown(prices):
    xs = _nums(prices, 1, "finance.drawdown: non-empty price series required")
    peak, max_dd = xs[0], 0.0
    for x in xs:
        peak = max(peak, x)
        if peak > 0: max_dd = max(max_dd, (peak - x) / peak)
    return max_dd
def _dca(prices, amount):
    ps = _nums(prices, 1, "finance.dca: non-empty price series required")
    amt = _num(amount, "finance.dca: positive amount per period required")
    if amt <= 0: fail("finance.dca: positive amount per period required")
    invested, shares, peak, max_dd = 0.0, 0.0, 0.0, 0.0
    for p in ps:
        if p <= 0: fail("finance.dca: all prices must be > 0")
        invested, shares = invested + amt, shares + amt / p
        val = shares * p
        peak = max(peak, val)
        if peak > 0: max_dd = max(max_dd, (peak - val) / peak)
    fv = shares * ps[-1]
    return {"total_invested": invested, "shares": shares, "final_value": fv,
            "avg_cost": invested / shares, "total_return": (fv - invested) / invested, "max_drawdown": max_dd}
def _volatility(prices, annualize=252):
    ps = _nums(prices, 3, "finance.volatility: >=3 prices required")
    if any([p <= 0 for p in ps]): fail("finance.volatility: prices must be > 0")
    return _sd([math.log(ps[i] / ps[i - 1]) for i in range(1, len(ps))]) * math.sqrt(_opt(annualize, 252, True))
def _risk_ratio(returns, rf, annualize, downside, name):
    rs = _nums(returns, 2, name + ": >=2 period returns required")
    ann = _opt(annualize, 252, True)
    ex = [r - _opt(rf, 0) / ann for r in rs]
    den = math.sqrt(_sum([x * x for x in ex if x < 0]) / len(rs)) if downside else _sd(ex)
    return 0.0 if den == 0 else (_sum(ex) / len(rs)) / den * math.sqrt(ann)
def _sharpe(returns, rf=0, annualize=252): return _risk_ratio(returns, rf, annualize, False, "finance.sharpe")
def _sortino(returns, rf=0, annualize=252): return _risk_ratio(returns, rf, annualize, True, "finance.sortino")
def _sma(prices, window):
    msg = "finance.sma: valid price list with len >= window required"
    _pos_int(window, msg)
    ps = _nums(prices, window, msg)
    out, acc = [], 0.0
    for i in range(len(ps)):
        acc += ps[i] - (ps[i - window] if i >= window else 0.0)
        if i + 1 >= window: out.append(acc / window)
    return out
def _ema(prices, window):
    msg = "finance.ema: non-empty price list and positive window required"
    _pos_int(window, msg)
    return _ema_list(_nums(prices, 1, msg), window)
def _rsi(prices, period=14):
    msg = "finance.rsi: len(prices) must be > period"
    _pos_int(period, msg)
    ps = _nums(prices, period + 1, msg)
    ag, al = 0.0, 0.0
    for i in range(1, len(ps)):
        d = ps[i] - ps[i - 1]
        g, l = max(d, 0.0), max(-d, 0.0)
        if i <= period:
            ag, al = ag + g, al + l
            if i == period: ag, al = ag / period, al / period
        else:
            ag, al = (ag * (period - 1) + g) / period, (al * (period - 1) + l) / period
    return 100.0 if al == 0 else 100.0 - 100.0 / (1.0 + ag / al)
def _macd(prices, fast=12, slow=26, signal=9):
    msg = "finance.macd: >=2 prices and positive periods required"
    for p in (fast, slow, signal): _pos_int(p, msg)
    ps = _nums(prices, 2, msg)
    ef, es = _ema_list(ps, fast), _ema_list(ps, slow)
    dif = [ef[i] - es[i] for i in range(len(ps))]
    dea = _ema_list(dif, signal)
    return {"dif": dif[-1], "dea": dea[-1], "hist": 2.0 * (dif[-1] - dea[-1])}
def _bollinger(prices, window=20, k=2.0):
    msg = "finance.bollinger: len(prices) must be >= window (>=2)"
    _pos_int(window, msg, 2)
    ps = _nums(prices, window, msg)
    kv, tail = _opt(k, 2.0, True), ps[len(ps) - window:]
    mid = _sum(tail) / window
    sd = math.sqrt(_sum([(x - mid) * (x - mid) for x in tail]) / window)
    up, lo = mid + kv * sd, mid - kv * sd
    return {"upper": up, "mid": mid, "lower": lo, "bandwidth": (up - lo) / mid if mid != 0 else 0.0}
def _bs_option(S, K, T, r, sigma, kind="call"):
    Sv, Kv, Tv, rv, sig = [_num(v, "finance.bs_option: S, K, T, r, sigma must be numeric") for v in (S, K, T, r, sigma)]
    if type(kind) != "string": fail("finance.bs_option: kind must be string")
    if Sv <= 0 or Kv <= 0 or Tv <= 0 or sig <= 0: fail("finance.bs_option: S, K, T, sigma must be > 0")
    sqT = math.sqrt(Tv)
    d1 = (math.log(Sv / Kv) + (rv + 0.5 * sig * sig) * Tv) / (sig * sqT)
    d2, pdf1, disc = d1 - sig * sqT, math.exp(-0.5 * d1 * d1) / _SQRT2PI, math.exp(-rv * Tv)
    s = -1.0 if kind.strip().lower() == "put" else 1.0
    a, b = _cdf(s * d1), _cdf(s * d2)
    return {"price": s * (Sv * a - Kv * disc * b), "delta": a if s > 0 else _cdf(d1) - 1.0,
            "gamma": pdf1 / (Sv * sig * sqT), "theta": (-Sv * pdf1 * sig / (2.0 * sqT) - s * rv * Kv * disc * b) / 365.0,
            "vega": Sv * pdf1 * sqT / 100.0, "rho": s * Kv * Tv * disc * b / 100.0}

stats = module("stats", mean=_mean, median=_median, stdev=_stdev, percentile=_percentile, corr=_corr, linreg=_linreg)
finance = module("finance", pmt=_pmt, npv=_npv, irr=_irr, xirr=_xirr, cagr=_cagr, drawdown=_drawdown, dca=_dca,
                 volatility=_volatility, sharpe=_sharpe, sortino=_sortino, sma=_sma, ema=_ema, rsi=_rsi,
                 macd=_macd, bollinger=_bollinger, bs_option=_bs_option)

# chart normalizers (aliases, positional shorthands, blank guards -> single Go _render bridge)
_CARD_HDR = ("heading", "title", "name", "label", "header")
_CARD_ITM = ("items", "body", "content", "text", "lines", "points", "bullets", "desc", "description", "details")
def _is_seq(v): return type(v) in ("list", "tuple", "range")
def _is_mat(v): return _is_seq(v) and len(v) > 0 and type(v[0]) in ("list", "tuple")
def _strs(v): return [_s(x) for x in v] if _is_seq(v) else []
def _chk_kw(fn, kw, allowed, usage=""):
    for k in kw:
        if k not in allowed: fail("%s: unexpected keyword argument %r%s" % (fn, k, usage))
def _chk_str(fn, _u="", **kw):
    for name, v in kw.items():
        if type(v) != "string": fail("%s: %s must be string%s" % (fn, name, _u))
def _card_items(v): return [ln.strip() for ln in (v.split("\n") if type(v) == "string" else _strs(v)) if ln.strip()]
def _mk_candle(lbl, vals, vol, msg):
    o, h, l, c = [_num(x, msg) for x in vals]
    return {"label": _s(lbl), "open": o, "high": h, "low": l, "close": c, "volume": _opt(vol, 0.0)}
def _tree_node(v):
    if type(v) == "string": return {"label": v.strip(), "sub": "", "children": []}, []
    if type(v) in ("list", "tuple"):
        if not v: fail("chart.tree: node list must be non-empty")
        sub, ch = (v[1], []) if len(v) >= 2 and type(v[1]) == "string" else ("", v[1] if len(v) >= 2 and _is_seq(v[1]) else [])
        return {"label": _s(v[0]), "sub": sub, "children": []}, ch
    if type(v) != "dict": fail("chart.tree: node must be a dict {'label': '...', 'children': [...]} or string")
    lbl = _ps(v, ("label", "name", "title", "text", "heading"))
    if not lbl.strip(): fail("chart.tree: each node dict requires a non-empty 'label' (or 'name'/'title')")
    sv = _pick(v, ("sub", "subtitle", "desc", "description", "members", "note", "detail", "role"))
    sub = sv if type(sv) == "string" else (" · ".join(_strs(sv)) if _is_seq(sv) else _s(sv))
    cv = _pick(v, ("children", "nodes", "items", "subs", "branches"))
    if cv != None and not _is_seq(cv): fail("chart.tree: children must be a list of child nodes")
    return {"label": lbl, "sub": sub, "children": []}, (cv if cv != None else [])

def _make_chart(_render):
    def _mk_series(kind):
        def fn(title, labels=None, data=None, x=None, dates=None, y=None, values=None, series=None):
            _chk_str("chart." + kind, title=title)
            lbls, dat = _first(labels, x, dates), _first(data, y, values, series)
            if dat == None: fail("chart.%s: missing required argument 'data' (list or dict of series)" % kind)
            if type(dat) == "dict":
                ser = [{"name": _s(k), "values": dat[k]} for k in sorted(dat.keys())]
            elif _is_seq(dat) and len(dat) > 0 and type(dat[0]) == "dict":
                ser = []
                for i, d in enumerate(dat):
                    if type(d) != "dict": fail("expected series dict at index %d" % i)
                    name, vals = _ps(d, ("name", "label", "title")), _pick(d, ("values", "data", "y"))
                    if vals == None: fail("series dict %r missing 'values' key" % name)
                    ser.append({"name": name, "values": vals})
            elif _is_seq(dat): ser = [{"name": "Value", "values": dat}]
            else: fail("expected iterable, got " + type(dat))
            return _render(kind, {"title": title, "labels": _strs(lbls), "series": ser})
        return fn
    def _pie(title, labels, values=None, data=None):
        _chk_str("chart.pie", title=title)
        vals = _first(values, data)
        if vals == None: fail("chart.pie: missing required argument 'values'")
        return _render("pie", {"title": title, "labels": _strs(labels), "values": vals})
    def _kline(title, candles=None, subtitle="", labels=None, dates=None, open=None, o=None, high=None, h=None, low=None, l=None, close=None, c=None, volume=None, vol=None, v=None):
        _chk_str("chart.kline", title=title, subtitle=subtitle)
        out = []
        if candles != None:
            if not _is_seq(candles): fail("chart.kline: candles must be a list of [label, open, high, low, close, vol?] or dicts")
            for item in candles:
                if type(item) == "dict":
                    out.append(_mk_candle(_pick(item, ("label", "date", "time", "x")),
                                          [_pick(item, ks) for ks in (("open", "o"), ("high", "h"), ("low", "l"), ("close", "c"))],
                                          _pick(item, ("volume", "vol", "v")), "chart.kline: candle dict requires numeric open, high, low, close"))
                elif _is_seq(item) and len(item) >= 5:
                    out.append(_mk_candle(item[0], item[1:5], item[5] if len(item) >= 6 else 0.0, "chart.kline: candle row requires numeric [label, open, high, low, close]"))
            if not out: fail("chart.kline: candles must contain at least one valid [label, open, high, low, close] entry")
        else:
            os, hs, ls, cs = _first(open, o), _first(high, h), _first(low, l), _first(close, c)
            if None in (os, hs, ls, cs):
                fail("chart.kline: provide candles=[[label,o,h,l,c,vol?],...] OR columnar open/high/low/close (plus optional labels/dates & volume)")
            os, hs, ls, cs = [_nums(x, 0, "chart.kline: " + n) for x, n in ((os, "open"), (hs, "high"), (ls, "low"), (cs, "close"))]
            n = len(os)
            if n == 0 or len(hs) != n or len(ls) != n or len(cs) != n:
                fail("chart.kline: open(%d)/high(%d)/low(%d)/close(%d) must be non-empty and equal length" % (len(os), len(hs), len(ls), len(cs)))
            lbls, vs = _strs(_first(labels, dates)), _first(volume, vol, v)
            vs = _nums(vs, 0, "chart.kline: volume") if vs != None else []
            out = [{"label": lbls[i] if i < len(lbls) and lbls[i] else str(i + 1),
                    "open": os[i], "high": hs[i], "low": ls[i], "close": cs[i], "volume": vs[i] if i < len(vs) else 0.0} for i in range(n)]
        return _render("kline", {"title": title, "subtitle": subtitle, "candles": out})
    def _table(*args, **kw):
        usage = ' (usage: chart.table(title="标题", headers=["列1","列2"], rows=[["a","b"]]))'
        _chk_kw("chart.table", kw, ("title", "headers", "rows", "subtitle", "highlight_col", "columns", "cols", "data"), usage)
        title, subtitle, hcol = kw.get("title", ""), kw.get("subtitle", ""), kw.get("highlight_col", -1)
        hdrs, rows = _first(kw.get("headers"), kw.get("columns"), kw.get("cols")), _first(kw.get("rows"), kw.get("data"))
        if args:
            if type(args[0]) == "string":
                if len(args) > 5 or "title" in kw: fail("chart.table: invalid positional arguments" + usage)
                title, hdrs, rows, subtitle, hcol = _pos_fill(args, (title, hdrs, rows, subtitle, hcol))
            elif len(args) == 1:
                if hdrs != None and rows == None: rows = args[0]
                elif rows != None and hdrs == None: hdrs = args[0]
                elif _is_mat(args[0]) and len(args[0]) >= 2: hdrs, rows = args[0][0], args[0][1:]
            elif len(args) == 2:
                if type(args[1]) == "string":
                    if "title" not in kw: title = args[1]
                    if (hdrs != None and rows == None) or (rows == None and _is_mat(args[0])): rows = args[0]
                    else: hdrs = args[0]
                elif _is_mat(args[0]) and not _is_mat(args[1]): rows, hdrs = args[0], args[1]
                else: hdrs, rows = args[0], args[1]
            elif len(args) == 3 and type(args[2]) == "string" and "title" not in kw:
                hdrs, rows, title = args[0], args[1], args[2]
            else: fail("chart.table: invalid positional arguments" + usage)
        _chk_str("chart.table", _u=usage, title=title, subtitle=subtitle)
        if type(hcol) != "int": fail("chart.table: highlight_col must be int" + usage)
        if hdrs == None or rows == None: fail("chart.table: requires 'headers' and 'rows'" + usage)
        if not _is_seq(rows): fail("chart.table: rows must be a list of lists, got " + type(rows))
        return _render("table", {"title": title, "subtitle": subtitle, "headers": _strs(hdrs), "rows": [_strs(r) for r in rows], "highlightCol": hcol})
    def _card(*args, **kw):
        usage = ' (usage: chart.card(title="标题", sections=[{"heading":"小节","items":["要点1"]}]))'
        _chk_kw("chart.card", kw, ("title", "sections", "subtitle", "footer", "items", "data"), usage)
        title, subtitle, footer = kw.get("title", ""), kw.get("subtitle", ""), kw.get("footer", "")
        secs = _first(kw.get("sections"), kw.get("items"), kw.get("data"))
        if args:
            if type(args[0]) == "string":
                if len(args) > 4 or "title" in kw: fail("chart.card: invalid positional arguments" + usage)
                title, secs, subtitle, footer = _pos_fill(args, (title, secs, subtitle, footer))
            elif secs == None:
                secs = args[0]
                if len(args) >= 2 and type(args[1]) == "string":
                    if "title" not in kw: title = args[1]
                    elif "subtitle" not in kw: subtitle = args[1]
            else: fail("chart.card: unexpected positional argument" + usage)
        _chk_str("chart.card", _u=usage, title=title, subtitle=subtitle, footer=footer)
        if secs == None: fail("chart.card: requires 'sections'" + usage)
        if not _is_seq(secs): fail("chart.card: sections must be a list of {'heading': '...', 'items': ['...']} dicts, got " + type(secs))
        out, total = [], 0
        for item in secs:
            if type(item) == "dict":
                iv = _pick(item, _CARD_ITM)
                its = _card_items(iv) if iv != None else []
                if not its:
                    unk = sorted([k for k in item if k not in _CARD_HDR and k not in _CARD_ITM])
                    if unk: fail("chart.card: unrecognized section key(s) %s; use {'heading': '...', 'items': ['...']}" % str(unk))
                out.append({"heading": _ps(item, _CARD_HDR), "items": its})
            elif _is_seq(item) and len(item) >= 2: out.append({"heading": _s(item[0]), "items": _card_items(item[1])})
            else: fail("chart.card: each section must be {'heading': '...', 'items': ['...']} or [heading, items], got " + type(item))
            total += len(out[-1]["items"])
        if not out: fail("chart.card: sections must be non-empty; pass sections=[{'heading': '...', 'items': ['...']}]")
        if total == 0: fail("chart.card: all sections have empty items; provide non-empty 'items' list (or 'body' text) in each section")
        return _render("card", {"title": title, "subtitle": subtitle, "sections": out, "footer": footer})
    def _tree(title, root=None, subtitle="", tree=None, data=None):
        _chk_str("chart.tree", title=title, subtitle=subtitle)
        raw = _first(root, tree, data)
        if raw == None: fail("chart.tree: missing required argument 'root' ({'label': '...', 'children': [...]})")
        rnode, rch = _tree_node(raw)
        stack = [(rnode, rch, 1)]
        while stack:
            parent, children, depth = stack.pop()
            if depth > 8: continue
            for c in children:
                cn, cch = _tree_node(c)
                parent["children"].append(cn)
                if cch: stack.append((cn, cch, depth + 1))
        return _render("tree", {"title": title, "subtitle": subtitle, "root": rnode})
    def _flow(title, nodes=None, edges=None, direction="TB", subtitle=""):
        _chk_str("chart.flow", title=title, direction=direction, subtitle=subtitle)
        nn, ee = [], []
        if nodes != None:
            if not _is_seq(nodes): fail("chart.flow: nodes must be a list, got " + type(nodes))
            for item in nodes:
                if type(item) == "string" and item.strip():
                    nn.append({"id": item.strip(), "label": item.strip()})
                elif type(item) == "dict":
                    nid, lbl = _ps(item, ("id", "key", "name")), _ps(item, ("label", "title", "text", "name"))
                    nn.append({"id": nid or lbl, "label": lbl or nid, "sub": _ps(item, ("sub", "subtitle", "desc", "note")),
                               "shape": _ps(item, ("shape", "type", "kind")).lower(), "group": _ps(item, ("group", "subgraph", "layer", "cluster"))})
                elif _is_seq(item) and len(item) >= 2:
                    nn.append({"id": _s(item[0]), "label": _s(item[1]), "shape": _at(item, 2).lower(), "group": _at(item, 3)})
        if edges != None:
            if not _is_seq(edges): fail("chart.flow: edges must be a list of [from, to, label?] or dicts, got " + type(edges))
            for item in edges:
                if type(item) == "dict":
                    e = {"from": _ps(item, ("from", "src", "source", "u")), "to": _ps(item, ("to", "dst", "target", "v")),
                         "label": _ps(item, ("label", "text", "name")), "style": _ps(item, ("style", "kind")).lower()}
                elif _is_seq(item) and len(item) >= 2:
                    e = {"from": _s(item[0]), "to": _s(item[1]), "label": _at(item, 2), "style": _at(item, 3).lower()}
                else: continue
                if e["from"] and e["to"]: ee.append(e)
        return _render("flow", {"title": title, "subtitle": subtitle, "direction": direction, "nodes": nn, "edges": ee})
    def _mermaid(code, title="", subtitle=""):
        _chk_str("chart.mermaid", code=code, title=title, subtitle=subtitle)
        return _render("mermaid", {"code": code, "title": title, "subtitle": subtitle})
    def _timeline(title, events=None, subtitle="", items=None):
        _chk_str("chart.timeline", title=title, subtitle=subtitle)
        evs = _first(events, items)
        if evs == None: fail("chart.timeline: missing required argument 'events' ([{'date':'...','title':'...','desc':'...'}])")
        if not _is_seq(evs): fail("chart.timeline: events must be a list of {'date','title','desc'} dicts, got " + type(evs))
        out = []
        for item in evs:
            if type(item) == "dict":
                out.append({"date": _ps(item, ("date", "time", "when", "year", "label")),
                            "title": _ps(item, ("title", "event", "heading", "name")),
                            "desc": _ps(item, ("desc", "description", "body", "detail", "content", "text"))})
            elif _is_seq(item) and len(item) >= 2:
                out.append({"date": _s(item[0]), "title": _s(item[1]), "desc": _at(item, 2)})
        if not out: fail("chart.timeline: events must be non-empty")
        return _render("timeline", {"title": title, "subtitle": subtitle, "events": out})
    return module("chart", line=_mk_series("line"), bar=_mk_series("bar"), scatter=_mk_series("scatter"),
                  pie=_pie, kline=_kline, compare=_mk_series("compare"), table=_table, card=_card,
                  tree=_tree, org=_tree, flow=_flow, mermaid=_mermaid, timeline=_timeline)
`
