package tool

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"strings"
	"sync"
	"sync/atomic"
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
)

// ErrStarlarkOOMBlocked is returned by the AST pre-validator when a script attempts an OOM DoS pattern.
var (
	ErrStarlarkOOMBlocked = errors.New("compute: blocked unsafe allocation pattern in Starlark AST")
	computeFileOpts       = &syntax.FileOptions{Set: true, While: true, TopLevelControl: true, GlobalReassign: true}
)

type (
	ComputeArgs struct {
		Code string `json:"code" jsonschema:"required" jsonschema_description:"Starlark (no **, f-strings, %.2f, import, class, try; use math.pow/fmt(x,2)/round). Modules: math,json,time,stats,finance,chart. chart API: line/bar/scatter/compare(title,labels,data), pie(title,labels,values), kline(title,candles), table(title,headers,rows,subtitle='',highlight_col=-1), card(title,sections=[{'heading','items'}],subtitle='',footer=''), itinerary(title,days,subtitle='',checklist=[],footer=''), route_map(title,stops,hotel,subtitle='',footer=''), tree/org/flow/mermaid/timeline. Use print()."`
	}
	ComputeTool struct {
		mu       sync.RWMutex
		renderer *ChartRenderer
		maxSteps uint64
		timeout  time.Duration
	}
)

func NewComputeTool(fontPath string, maxSteps, timeoutSec int) *ComputeTool {
	return &ComputeTool{renderer: NewChartRenderer(fontPath), maxSteps: uint64(cmp.Or(maxSteps, 500000)), timeout: time.Duration(cmp.Or(timeoutSec, 3)) * time.Second}
}
func (t *ComputeTool) UpdateConfig(fontPath string, maxSteps, timeoutSec int) {
	t.mu.Lock()
	if strings.TrimSpace(fontPath) != "" {
		t.renderer = NewChartRenderer(fontPath)
	}
	if maxSteps > 0 {
		t.maxSteps = uint64(maxSteps)
	}
	if timeoutSec > 0 {
		t.timeout = time.Duration(timeoutSec) * time.Second
	}
	t.mu.Unlock()
}
func (t *ComputeTool) Renderer() *ChartRenderer {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.renderer
}
func (t *ComputeTool) Name() string   { return "compute" }
func (t *ComputeTool) ReadOnly() bool { return true }
func (t *ComputeTool) Description() string {
	return "Run Starlark calculations and render PNG charts/tables/cards/itinerary/route_map/diagrams."
}
func identName(e syntax.Expr) string {
	if id, ok := e.(*syntax.Ident); ok {
		return id.Name
	}
	return ""
}

// ValidateStarlarkAST inspects the parsed AST before execution to block single-step & exponential OOM DoS
// such as `[0] * 100000000`, `n = 10**8; [0] * n`, `"a" * n`, `range(100000000)`, `x *= n`, or loop self-doubling.
func ValidateStarlarkAST(src string) (*syntax.File, error) {
	file, err := computeFileOpts.Parse("compute.star", src, 0)
	if err != nil {
		if strings.Contains(err.Error(), "got '**'") {
			return nil, fmt.Errorf("compute: syntax error: %w (Starlark does not support **; use math.pow(a, b) instead)", err)
		}
		return nil, fmt.Errorf("compute: syntax error: %w", err)
	}
	seqMul := make(map[string]int64) // sequence var -> estimated repeat multiplier (>=1)
	var blockErr error
	block := func(format string, args ...any) bool {
		blockErr = fmt.Errorf("%w: "+format, append([]any{ErrStarlarkOOMBlocked}, args...)...)
		return false
	}
	checkSeqMul := func(seqExpr, countExpr syntax.Expr) bool {
		if baseMul, isSeq := seqMultiplier(seqExpr, seqMul); isSeq {
			if val, ok := evalConstInt(countExpr); !ok || val > maxStarlarkRepeatMul || val < 0 || (baseMul > 1 && val > maxStarlarkRepeatMul/baseMul) {
				return block("sequence multiplication requires small constant <= %d", maxStarlarkRepeatMul)
			}
		} else if _, isCall := seqExpr.(*syntax.CallExpr); isCall {
			if val, ok := evalConstInt(countExpr); ok && val > maxStarlarkRepeatMul {
				return block("multiplication by large constant (%d) exceeds %d", val, maxStarlarkRepeatMul)
			}
		}
		return true
	}
	var walk func(n syntax.Node, inLoop bool, loopMut map[string]struct{}, funcParams map[string]struct{})
	walkLoop := func(hdr syntax.Expr, body []syntax.Stmt, inLoop bool, loopMut map[string]struct{}, funcParams map[string]struct{}) bool {
		walk(hdr, inLoop, loopMut, funcParams)
		merged := maps.Clone(loopMut)
		if merged == nil {
			merged = make(map[string]struct{})
		}
		collectLoopMutatedVars(body, merged)
		for _, st := range body {
			walk(st, true, merged, funcParams)
		}
		return false
	}
	walk = func(n syntax.Node, inLoop bool, loopMut map[string]struct{}, funcParams map[string]struct{}) {
		if blockErr != nil || n == nil {
			return
		}
		syntax.Walk(n, func(cur syntax.Node) bool {
			if blockErr != nil || cur == nil {
				return false
			}
			switch x := cur.(type) {
			case *syntax.DefStmt:
				nextParams := maps.Clone(funcParams)
				if nextParams == nil {
					nextParams = make(map[string]struct{}, len(x.Params))
				}
				for _, p := range x.Params {
					collectParamNames(p, nextParams)
				}
				for _, st := range x.Body {
					walk(st, inLoop, loopMut, nextParams)
				}
				return false
			case *syntax.ForStmt:
				return walkLoop(x.X, x.Body, inLoop, loopMut, funcParams)
			case *syntax.WhileStmt:
				return walkLoop(x.Cond, x.Body, inLoop, loopMut, funcParams)
			case *syntax.AssignStmt:
				if lhs := identName(x.LHS); lhs != "" {
					_, lhsIsParam := funcParams[lhs]
					if m, isSeq := seqMultiplier(x.RHS, seqMul); isSeq {
						if m > maxStarlarkRepeatMul {
							return block("sequence size amplification (%d) exceeds %d", m, maxStarlarkRepeatMul)
						}
						seqMul[lhs] = max(seqMul[lhs], m)
					}
					if x.Op == syntax.PLUS_EQ {
						rhsName := identName(x.RHS)
						rhsMul, rhsIsSeq := seqMultiplier(x.RHS, seqMul)
						_, rhsIsParam := funcParams[rhsName]
						if seqMul[lhs] > 0 || rhsIsSeq || (lhsIsParam && (rhsName == lhs || rhsIsParam)) {
							if inLoop {
								return block("sequence growth (+=) inside loop on %s", lhs)
							}
							combined := seqMul[lhs] + max(rhsMul, 1)
							if combined > maxStarlarkRepeatMul {
								return block("sequence growth (+=) exceeds %d", maxStarlarkRepeatMul)
							}
							seqMul[lhs] = combined
						}
					}
					if x.Op == syntax.EQ {
						if bin, isBin := x.RHS.(*syntax.BinaryExpr); isBin && bin.Op == syntax.PLUS {
							_, lx := seqMultiplier(bin.X, seqMul)
							_, ly := seqMultiplier(bin.Y, seqMul)
							nx, ny := identName(bin.X), identName(bin.Y)
							_, px := funcParams[nx]
							_, py := funcParams[ny]
							selfDoubling := nx == lhs && ny == lhs
							paramGrowth := (lhsIsParam || px || py) && (lx || ly || px || py) && (nx == lhs || ny == lhs)
							if inLoop && ((lx && ly && (nx != "" || ny != "")) || selfDoubling || paramGrowth) {
								return block("sequence concatenation growth inside loop on %s", lhs)
							}
						}
					}
				}
				if x.Op == syntax.STAR_EQ {
					lhs := identName(x.LHS)
					_, lhsIsParam := funcParams[lhs]
					val, ok := evalConstInt(x.RHS)
					if (ok && val > maxStarlarkRepeatMul) ||
						(!ok && (seqMul[lhs] > 0 || lhsIsParam || inLoop)) ||
						(inLoop && (seqMul[lhs] > 0 || lhsIsParam) && (!ok || val > 1)) {
						return block("unsafe augmented multiplication (*=)")
					}
				}
			case *syntax.BinaryExpr:
				if x.Op == syntax.STAR && (!checkSeqMul(x.X, x.Y) || !checkSeqMul(x.Y, x.X)) {
					return false
				}
			case *syntax.CallExpr:
				if identName(x.Fn) == "range" {
					for _, arg := range x.Args {
						if val, ok := evalConstInt(arg); ok && (val > maxStarlarkRangeLen || val < -maxStarlarkRangeLen) {
							return block("range(%d) exceeds %d", val, maxStarlarkRangeLen)
						}
					}
				}
				if dot, ok := x.Fn.(*syntax.DotExpr); ok {
					switch dot.Name.Name {
					case "append":
						if inLoop && len(x.Args) >= 1 {
							if m, isSeq := seqMultiplier(x.Args[0], seqMul); isSeq && m > 64 {
								return block("list.append with large sequence (%d) inside loop can amplify memory", m)
							}
						}
					case "extend":
						if inLoop {
							_, recvParam := funcParams[identName(dot.X)]
							if m, isSeq := seqMultiplier(dot.X, seqMul); (isSeq && m > 0) || recvParam {
								return block("list.extend inside loop can exponentially amplify memory")
							}
						}
					case "replace":
						// Block OOM amplification via s.replace(sub, huge_str) when receiver/replacement is a large sequence or loop-mutated.
						if inLoop && (exprReferencesAny(dot.X, loopMut) || (len(x.Args) >= 2 && exprReferencesAny(x.Args[1], loopMut))) {
							return block("string.replace inside loop can exponentially amplify memory")
						}
						if len(x.Args) >= 2 {
							rm, _ := seqMultiplier(dot.X, seqMul)
							am, _ := seqMultiplier(x.Args[1], seqMul)
							if (rm > 64 && am > 64) || rm*am > maxStarlarkRepeatMul*4 {
								return block("string.replace amplification exceeds safe limit")
							}
						}
					case "join":
						// Block OOM amplification via sep.join(items) in loops or with large separator/sequence multipliers.
						if inLoop && (exprReferencesAny(dot.X, loopMut) || (len(x.Args) >= 1 && exprReferencesAny(x.Args[0], loopMut))) {
							return block("string.join inside loop can exponentially amplify memory")
						}
						if len(x.Args) >= 1 {
							rm, _ := seqMultiplier(dot.X, seqMul)
							am, amKnown := seqMultiplier(x.Args[0], seqMul)
							if !amKnown {
								am = 256
							}
							if (rm > 64 && am > 64) || am > maxStarlarkRepeatMul*4 || (rm > 0 && am > (maxStarlarkRepeatMul*4)/rm) {
								return block("string.join amplification exceeds safe limit")
							}
						}
					}
				}
			}
			return true
		})
	}
	walk(file, false, nil, nil)
	return file, blockErr
}

func collectParamNames(e syntax.Expr, out map[string]struct{}) {
	switch p := e.(type) {
	case *syntax.Ident:
		out[p.Name] = struct{}{}
	case *syntax.BinaryExpr:
		if p.Op == syntax.EQ {
			collectParamNames(p.X, out)
		}
	case *syntax.UnaryExpr:
		collectParamNames(p.X, out)
	}
}

func collectLoopMutatedVars(body []syntax.Stmt, out map[string]struct{}) {
	var recordTarget func(e syntax.Expr)
	recordTarget = func(e syntax.Expr) {
		switch t := e.(type) {
		case *syntax.Ident:
			out[t.Name] = struct{}{}
		case *syntax.ParenExpr:
			recordTarget(t.X)
		case *syntax.TupleExpr:
			for _, elem := range t.List {
				recordTarget(elem)
			}
		case *syntax.ListExpr:
			for _, elem := range t.List {
				recordTarget(elem)
			}
		case *syntax.IndexExpr:
			recordTarget(t.X)
		}
	}
	for _, st := range body {
		syntax.Walk(st, func(cur syntax.Node) bool {
			switch x := cur.(type) {
			case *syntax.AssignStmt:
				recordTarget(x.LHS)
			case *syntax.CallExpr:
				if dot, ok := x.Fn.(*syntax.DotExpr); ok {
					switch dot.Name.Name {
					case "append", "extend", "insert", "update", "setdefault":
						recordTarget(dot.X)
					}
				}
			}
			return true
		})
	}
}

func exprReferencesAny(e syntax.Expr, vars map[string]struct{}) bool {
	if e == nil || len(vars) == 0 {
		return false
	}
	found := false
	syntax.Walk(e, func(cur syntax.Node) bool {
		if found {
			return false
		}
		if id, ok := cur.(*syntax.Ident); ok {
			if _, hit := vars[id.Name]; hit {
				found = true
				return false
			}
		}
		return true
	})
	return found
}

func constRangeLen(args []syntax.Expr) (int64, bool) {
	if len(args) == 0 || len(args) > 3 {
		return 0, false
	}
	vals := make([]int64, len(args))
	for i, a := range args {
		v, ok := evalConstInt(a)
		if !ok {
			return 0, false
		}
		vals[i] = v
	}
	var start, stop, step int64 = 0, vals[0], 1
	if len(vals) >= 2 {
		start, stop = vals[0], vals[1]
	}
	if len(vals) == 3 {
		step = vals[2]
	}
	if step == 0 {
		return 0, false
	}
	n := safeRangeLen(start, stop, step)
	if n > math.MaxInt64 {
		return math.MaxInt64, true
	}
	return int64(n), true
}

func seqMultiplier(e syntax.Expr, seqMul map[string]int64) (int64, bool) {
	const capLimit = maxStarlarkRepeatMul*4 + 1
	switch x := e.(type) {
	case *syntax.ListExpr:
		var total int64
		for _, elem := range x.List {
			em, _ := seqMultiplier(elem, seqMul)
			total += max(em, 1)
			if total >= capLimit {
				return capLimit, true
			}
		}
		return max(total, 1), true
	case *syntax.TupleExpr:
		var total int64
		for _, elem := range x.List {
			em, _ := seqMultiplier(elem, seqMul)
			total += max(em, 1)
			if total >= capLimit {
				return capLimit, true
			}
		}
		return max(total, 1), true
	case *syntax.Comprehension:
		bodyW, _ := seqMultiplier(x.Body, seqMul)
		prod := max(bodyW, 1)
		for _, cl := range x.Clauses {
			fc, ok := cl.(*syntax.ForClause)
			if !ok {
				continue
			}
			var iterW int64 = 64
			if call, isCall := fc.X.(*syntax.CallExpr); isCall && identName(call.Fn) == "range" {
				if n, cok := constRangeLen(call.Args); cok {
					iterW = max(n, 1)
				} else if prod > 64 {
					iterW = maxStarlarkRangeLen
				} else {
					iterW = 256
				}
			} else if m, mok := seqMultiplier(fc.X, seqMul); mok {
				iterW = max(m, 1)
			}
			if prod > capLimit/max(iterW, 1) {
				return capLimit, true
			}
			prod *= iterW
		}
		return prod, true
	case *syntax.Literal:
		if x.Token == syntax.STRING {
			if s, ok := x.Value.(string); ok {
				return max(int64(len(s)), 1), true
			}
			return 1, true
		}
		return 0, false
	case *syntax.Ident:
		m, ok := seqMul[x.Name]
		return max(m, 1), ok
	case *syntax.ParenExpr:
		return seqMultiplier(x.X, seqMul)
	case *syntax.CallExpr:
		switch identName(x.Fn) {
		case "range":
			if n, ok := constRangeLen(x.Args); ok {
				return min(max(n, 1), maxStarlarkRepeatMul), true
			}
			return maxStarlarkRepeatMul, true
		case "list", "tuple":
			if len(x.Args) == 1 {
				return seqMultiplier(x.Args[0], seqMul)
			}
		}
		if dot, ok := x.Fn.(*syntax.DotExpr); ok {
			switch dot.Name.Name {
			case "join":
				if len(x.Args) >= 1 {
					rm, _ := seqMultiplier(dot.X, seqMul)
					am, amKnown := seqMultiplier(x.Args[0], seqMul)
					if !amKnown {
						am = 256
					}
					rm, am = max(rm, 1), max(am, 1)
					if rm > capLimit/am {
						return capLimit, true
					}
					return rm * am, true
				}
			case "replace":
				if len(x.Args) >= 2 {
					rm, _ := seqMultiplier(dot.X, seqMul)
					am, _ := seqMultiplier(x.Args[1], seqMul)
					rm, am = max(rm, 1), max(am, 1)
					if rm > capLimit/am {
						return capLimit, true
					}
					return rm * am, true
				}
			}
		}
	case *syntax.BinaryExpr:
		if x.Op == syntax.STAR {
			for _, p := range [2][2]syntax.Expr{{x.X, x.Y}, {x.Y, x.X}} {
				if base, ok := seqMultiplier(p[0], seqMul); ok {
					if val, cok := evalConstInt(p[1]); !cok || val <= 0 || base > maxStarlarkRepeatMul/val {
						return maxStarlarkRepeatMul + 1, true
					} else {
						return base * val, true
					}
				}
			}
		} else if x.Op == syntax.PLUS {
			lm, lok := seqMultiplier(x.X, seqMul)
			if rm, rok := seqMultiplier(x.Y, seqMul); lok || rok {
				return min(max(lm, 1)+max(rm, 1), maxStarlarkRepeatMul+1), true
			}
		}
	}
	return 0, false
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
		if r, rok := evalConstInt(x.Y); lok && rok {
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
	var summaries []string
	var inRender atomic.Bool
	chartMod, err := t.chartModule(ctx, pl.makeChart, &charts, &summaries, &inRender)
	if err != nil {
		return ToolResult{}, err
	}
	thread := &starlark.Thread{Name: "fatfish-compute", Print: func(_ *starlark.Thread, msg string) {
		if outBuf.Len() < maxStarlarkOutputLen {
			outBuf.WriteString(msg + "\n")
		}
	}}
	t.mu.RLock()
	maxSteps, execTimeout := t.maxSteps, t.timeout
	t.mu.RUnlock()
	thread.SetMaxExecutionSteps(maxSteps)
	defer context.AfterFunc(ctx, func() { thread.Cancel("execution cancelled") })()
	var cpuTimer *time.Timer
	var timerMu sync.Mutex
	var armTimer func(d time.Duration)
	armTimer = func(d time.Duration) {
		timerMu.Lock()
		defer timerMu.Unlock()
		if cpuTimer != nil {
			cpuTimer.Stop()
		}
		cpuTimer = time.AfterFunc(d, func() {
			if inRender.Load() {
				// Re-arm so Starlark code executing after a long PNG render still obeys the CPU timeout.
				armTimer(min(execTimeout, 500*time.Millisecond))
				return
			}
			thread.Cancel("execution timeout exceeded")
		})
	}
	armTimer(execTimeout)
	defer func() {
		timerMu.Lock()
		if cpuTimer != nil {
			cpuTimer.Stop()
			cpuTimer = nil
		}
		timerMu.Unlock()
	}()

	pre := starlark.StringDict{
		"math": pl.mathMod, "json": starjson.Module, "time": startime.Module,
		"stats": pl.stats, "finance": pl.finance, "chart": chartMod,
		"range": starlark.NewBuiltin("range", slSafeRange), "round": pl.round, "sum": pl.sum,
		"fmt": starlark.NewBuiltin("fmt", slFmt),
	}
	prog, err := starlark.FileProgram(file, pre.Has)
	if err != nil {
		return ToolResult{}, fmt.Errorf("compute: compile error: %w", err)
	}
	globals, err := prog.Init(thread, pre)
	if err != nil {
		if strings.Contains(err.Error(), "unknown conversion %.") || strings.Contains(err.Error(), "unknown conversion %f") {
			return ToolResult{}, fmt.Errorf("compute: runtime error: %w (Starlark %% does not support %%f/%%.2f; use fmt(x, 2) or round(x, 2) instead)", err)
		}
		return ToolResult{}, fmt.Errorf("compute: runtime error: %w", err)
	}
	output := strings.TrimSpace(outBuf.String())
	switch {
	case output != "":
		for _, s := range summaries {
			if !strings.Contains(output, s) {
				output += "\n" + s
			}
		}
	case globals["result"] != nil:
		output = globals["result"].String()
	case len(summaries) > 0:
		output = fmt.Sprintf("Generated %d chart image(s): %s", len(charts), strings.Join(summaries, "; "))
	default:
		output = "(executed successfully, no printed output)"
	}
	if len(output) > maxStarlarkOutputLen {
		output = output[:maxStarlarkOutputLen] + "\n...(truncated)"
	}
	return ToolResult{TextForLLM: output, DirectMedia: charts}, nil
}

func slFmt(_ *starlark.Thread, _ *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
	var val starlark.Value
	decimals := 2
	if err := starlark.UnpackArgs("fmt", args, kwargs, "val", &val, "decimals?", &decimals); err != nil {
		return nil, err
	}
	if decimals < 0 {
		decimals = 0
	} else if decimals > 12 {
		decimals = 12
	}
	switch v := val.(type) {
	case starlark.Float:
		return starlark.String(fmt.Sprintf("%.*f", decimals, float64(v))), nil
	case starlark.Int:
		f := float64(v.Float())
		return starlark.String(fmt.Sprintf("%.*f", decimals, f)), nil
	case starlark.String:
		return v, nil
	default:
		return starlark.String(val.String()), nil
	}
}

func safeRangeLen(start, stop, step int64) uint64 {
	if step > 0 {
		if stop <= start {
			return 0
		}
		return (uint64(stop)-uint64(start)-1)/uint64(step) + 1
	}
	if start <= stop {
		return 0
	}
	return (uint64(start)-uint64(stop)-1)/(-uint64(step)) + 1
}

func slSafeRange(thread *starlark.Thread, _ *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
	var a, b, step int64 = 0, 0, 1
	if err := starlark.UnpackPositionalArgs("range", args, kwargs, 1, &a, &b, &step); err != nil {
		return nil, err
	}
	if step == 0 {
		return nil, errors.New("range: step argument must not be zero")
	}
	start, stop := a, b
	if len(args) == 1 {
		start, stop = 0, a
	}
	if count := safeRangeLen(start, stop, step); count > maxStarlarkRangeLen {
		return nil, fmt.Errorf("%w: runtime range length %d exceeds %d", ErrStarlarkOOMBlocked, count, maxStarlarkRangeLen)
	}
	return starlark.Universe["range"].(*starlark.Builtin).CallInternal(thread, args, kwargs)
}

func slErfc(_ *starlark.Thread, _ *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
	var xVal starlark.Value
	if err := starlark.UnpackPositionalArgs("_erfc", args, kwargs, 1, &xVal); err != nil {
		return nil, err
	}
	if x, ok := starlark.AsFloat(xVal); ok {
		return starlark.Float(math.Erfc(x)), nil
	}
	return nil, fmt.Errorf("expected number, got %s", xVal.Type())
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
	Days                                     []ItineraryDay
	Checklist                                []string
	Stops                                    []RouteMapStop
	Hotel                                    *RouteMapHotel
}

func (t *ComputeTool) chartModule(ctx context.Context, makeChart starlark.Callable, charts *[]model.DirectMedia, summaries *[]string, inRender *atomic.Bool) (starlark.Value, error) {
	renderFn := starlark.NewBuiltin("_render_chart", func(_ *starlark.Thread, _ *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
		if len(*charts) >= maxChartsPerCompute {
			return nil, fmt.Errorf("chart: maximum of %d charts per compute call exceeded", maxChartsPerCompute)
		}
		var kind, rawJSON string
		if err := starlark.UnpackPositionalArgs("_render_chart", args, kwargs, 2, &kind, &rawJSON); err != nil {
			return nil, err
		}
		if len(rawJSON) > 256<<10 {
			return nil, fmt.Errorf("chart.%s: payload exceeds 256 KiB limit", kind)
		}
		var p chartPayload
		if err := json.Unmarshal([]byte(rawJSON), &p); err != nil {
			return nil, fmt.Errorf("chart.%s: invalid payload: %w", kind, err)
		}
		if len(p.Candles) > 300 {
			p.Candles = p.Candles[len(p.Candles)-300:]
		}
		if len(p.Labels) > 200 {
			p.Labels = p.Labels[:200]
		}
		if len(p.Values) > 200 {
			p.Values = p.Values[:200]
		}
		if inRender != nil {
			inRender.Store(true)
			defer inRender.Store(false)
		}
		pngBytes, filename, receipt, err := t.dispatchRender(ctx, kind, &p)
		if err != nil {
			return nil, err
		}
		*charts = append(*charts, model.DirectMedia{Data: pngBytes, MimeType: "image/png", Filename: filename, Caption: p.Title})
		*summaries = append(*summaries, receipt)
		return starlark.String(receipt), nil
	})
	mod, err := starlark.Call(&starlark.Thread{Name: "fatfish-chart-bind"}, makeChart, starlark.Tuple{renderFn}, nil)
	if err != nil {
		return nil, fmt.Errorf("compute: init chart module: %w", err)
	}
	mod.Freeze()
	return mod, nil
}

func (t *ComputeTool) dispatchRender(ctx context.Context, kind string, p *chartPayload) (pngBytes []byte, filename, receipt string, err error) {
	rend := t.Renderer().WithContext(ctx)
	prefix, filePrefix, flowFile, tlWarn := "", "", "flow.png", "some events or text were truncated"
	if kind == "mermaid" {
		pm, perr := ParseMermaid(p.Code)
		if perr != nil {
			return nil, "", "", perr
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
	var (
		rs      RenderStats
		ds      DiagramStats
		trunc   bool
		warnMsg string
	)
	switch kind {
	case "line", "bar", "scatter", "compare":
		if kind == "compare" {
			pngBytes, err = rend.RenderCompare(p.Title, p.Labels, p.Series)
		} else {
			pngBytes, err = rend.RenderLineOrBar(kind, p.Title, p.Labels, p.Series)
		}
		filename, receipt = kind+".png", fmt.Sprintf("rendered %s chart (%d bytes, %d series)", kind, len(pngBytes), len(p.Series))
	case "pie":
		pngBytes, err = rend.RenderPie(p.Title, p.Labels, p.Values)
		filename, receipt = filePrefix+"pie.png", fmt.Sprintf("rendered %spie chart (%d bytes, %d slices)", prefix, len(pngBytes), len(p.Values))
	case "kline":
		pngBytes, err = rend.RenderKlineWithSubtitle(p.Title, p.Subtitle, p.Candles)
		filename, receipt = "kline.png", fmt.Sprintf("rendered kline chart (%d bytes, %d candles)", len(pngBytes), len(p.Candles))
	case "table":
		pngBytes, rs, err = rend.RenderTableWithStats(p.Title, p.Subtitle, p.Headers, p.Rows, p.HighlightCol)
		filename, receipt, trunc, warnMsg = "table.png", fmt.Sprintf("rendered comparison table (%d bytes, %d cols x %d rows)", len(pngBytes), rs.Cols, rs.Rows), rs.Truncated, "truncated to fit max table limits"
	case "card":
		pngBytes, rs, err = rend.RenderCardWithStats(p.Title, p.Subtitle, p.Sections, p.Footer)
		filename, receipt, trunc, warnMsg = "card.png", fmt.Sprintf("rendered guide card (%d bytes, %d sections, %d items)", len(pngBytes), rs.Sections, rs.Items), rs.Truncated, "some text or sections were truncated"
	case "tree":
		pngBytes, ds, err = rend.RenderTreeWithStats(p.Title, p.Subtitle, p.Root)
		filename, receipt, trunc, warnMsg = "tree.png", fmt.Sprintf("rendered org/tree diagram (%d bytes, %d nodes, depth %d)", len(pngBytes), ds.Nodes, ds.Depth), ds.Truncated, "some nodes or text were truncated"
	case "flow":
		pngBytes, ds, err = rend.RenderFlowWithStats(p.Title, p.Subtitle, p.Direction, p.Nodes, p.Edges)
		filename, receipt, trunc, warnMsg = flowFile, fmt.Sprintf("rendered %sflow diagram (%d bytes, %d nodes, %d edges)", prefix, len(pngBytes), ds.Nodes, ds.Edges), ds.Truncated, "some nodes or text were truncated"
	case "timeline":
		pngBytes, ds, err = rend.RenderTimelineWithStats(p.Title, p.Subtitle, p.Events)
		filename, receipt, trunc, warnMsg = filePrefix+"timeline.png", fmt.Sprintf("rendered %stimeline (%d bytes, %d events)", prefix, len(pngBytes), ds.Events), ds.Truncated, tlWarn
	case "itinerary":
		pngBytes, rs, err = rend.RenderItineraryWithStats(p.Title, p.Subtitle, p.Days, p.Checklist, p.Footer)
		filename, receipt, trunc, warnMsg = "itinerary.png", fmt.Sprintf("rendered itinerary card (%d bytes, %d days, %d stops)", len(pngBytes), rs.Sections, rs.Items), rs.Truncated, "some days or stops were truncated"
	case "route_map":
		pngBytes, rs, err = rend.RenderRouteMapWithStats(p.Title, p.Subtitle, p.Stops, p.Hotel, p.Footer)
		filename, receipt, trunc, warnMsg = "route_map.png", fmt.Sprintf("rendered route map (%d bytes, %d days, %d pins)", len(pngBytes), rs.Sections, rs.Items), rs.Truncated, "some pins were truncated"
	default:
		return nil, "", "", fmt.Errorf("chart: unknown render kind %q", kind)
	}
	if trunc {
		receipt += " [WARNING: " + warnMsg + "]"
	}
	return pngBytes, filename, receipt, err
}

// --- Preloaded frozen Starlark prelude (stats, finance, round, sum, chart normalizers) ---
type compiledPrelude struct {
	mathMod, stats, finance *starlarkstruct.Module
	round, sum              starlark.Value
	makeChart               starlark.Callable
}

var initPrelude = sync.OnceValues(func() (compiledPrelude, error) {
	mathMembers := make(starlark.StringDict, len(starmath.Module.Members)+2)
	maps.Copy(mathMembers, starmath.Module.Members)
	mathMembers["erf"] = starlark.NewBuiltin("erf", slErf)
	mathMembers["erfc"] = starlark.NewBuiltin("erfc", slErfc)
	mathMod := &starlarkstruct.Module{Name: "math", Members: mathMembers}
	mathMod.Freeze()

	pre := starlark.StringDict{
		"math": mathMod, "json": starjson.Module, "time": startime.Module,
		"module": starlark.NewBuiltin("module", starlarkstruct.MakeModule),
		"range":  starlark.NewBuiltin("range", slSafeRange), "_erfc": starlark.NewBuiltin("_erfc", slErfc),
	}
	g, err := starlark.ExecFileOptions(computeFileOpts, &starlark.Thread{Name: "fatfish-prelude"}, "prelude.star", computePrelude, pre)
	if err != nil {
		return compiledPrelude{}, fmt.Errorf("compute: init prelude: %w", err)
	}
	return compiledPrelude{mathMod: mathMod, stats: g["stats"].(*starlarkstruct.Module), finance: g["finance"].(*starlarkstruct.Module), round: g["_round"], sum: g["_sum"], makeChart: g["_make_chart"].(starlark.Callable)}, nil
})

func slErf(_ *starlark.Thread, _ *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
	var x starlark.Float
	if err := starlark.UnpackPositionalArgs("erf", args, kwargs, 1, &x); err != nil {
		return nil, err
	}
	return starlark.Float(math.Erf(float64(x))), nil
}

const computePrelude = `
_INF, _SQRT2, _SQRT2PI = float("inf"), math.sqrt(2.0), math.sqrt(2.0 * math.pi)
def _bad(x): return x == None or x != x or x == _INF or x == -_INF
def _cdf(x): return 0.5 * _erfc(-x / _SQRT2)
def _s(v): return "" if v == None else (v if type(v) == "string" else str(v))
def _at(seq, i): return _s(seq[i]) if len(seq) > i else ""
def _first(*vals): return ([v for v in vals if v != None] + [None])[0]
def _pick(d, ks): return ([d[k] for k in ks if k in d and d[k] != None] + [None])[0]
def _ps(d, ks): return _s(_pick(d, ks))
def _pmap(d, spec): return {k: _ps(d, ks) for k, ks in spec.items()}
def _is_seq(v): return type(v) in ("list", "tuple", "range")
def _is_mat(v): return _is_seq(v) and len(v) > 0 and type(v[0]) in ("list", "tuple")
def _strs(v): return [_s(x) for x in v] if _is_seq(v) else []
def _req(v, msg):
    if v == None: fail(msg)
    return v
def _req_seq(v, msg):
    if not _is_seq(v): fail(msg + ", got " + type(v))
    return v
def _pos_fill(args, defaults): return [args[i] if i < len(args) else defaults[i] for i in range(len(defaults))]
def _num(x, msg="expected number"):
    if type(x) not in ("int", "float"): fail(msg)
    return float(x)
def _nums(xs, min_len=0, msg="numeric list required"):
    if type(xs) in ("string", "dict"): fail(msg)
    out = [_num(x, msg) for x in xs]
    return out if len(out) >= min_len else fail(msg)
def _wnums(xs, w, min_len, msg, lo=1): return _nums(xs, min_len, msg) if type(w) == "int" and w >= lo else fail(msg)
def _opt(x, d, pos=False):
    v = float(x) if type(x) in ("int", "float") else float(d)
    return float(d) if (pos and v <= 0) else v
def _sum(xs, start=0):
    t = _num(start)
    for x in xs: t += _num(x)
    return t
def _round(x, ndigits=0):
    p = math.pow(10.0, ndigits) if type(ndigits) == "int" else fail("round: ndigits must be int")
    return math.round(_num(x) * p) / p
# stats
def _pct(xs, p):
    cp = sorted(xs)
    if p <= 0 or p >= 100: return cp[0 if p <= 0 else -1]
    pos = (p / 100.0) * (len(cp) - 1)
    lo, hi = int(math.floor(pos)), int(math.ceil(pos))
    return cp[lo] + (cp[hi] - cp[lo]) * (pos - lo)
def _sd(xs, ddof=1):
    m = _sum(xs) / len(xs)
    return math.sqrt(_sum([(x - m) * (x - m) for x in xs]) / (len(xs) - ddof))
def _xy(xs, ys, name):
    msg = name + ": equal-length numeric lists (>=2) required"
    a, b = _nums(xs, 2, msg), _nums(ys, 2, msg)
    if len(a) != len(b): fail(msg)
    mx, my = _sum(a) / len(a), _sum(b) / len(b)
    dx, dy = [x - mx for x in a], [y - my for y in b]
    return mx, my, _sum([x * y for x, y in zip(dx, dy)]), _sum([x * x for x in dx]), _sum([y * y for y in dy])
def _corr(xs, ys):
    _, _, cov, dx2, dy2 = _xy(xs, ys, "stats.corr")
    return 0.0 if dx2 * dy2 == 0 else cov / math.sqrt(dx2 * dy2)
def _linreg(xs, ys):
    mx, my, cov, vx, _ = _xy(xs, ys, "stats.linreg")
    s = cov / vx if vx != 0 else 0.0
    return {"slope": s, "intercept": my - s * mx}
stats = module("stats", corr=_corr, linreg=_linreg,
    mean=lambda xs: _sum(_nums(xs, 1, "stats.mean: non-empty numeric list required")) / len(xs),
    median=lambda xs: _pct(_nums(xs, 1, "stats.median: non-empty numeric list required"), 50.0),
    stdev=lambda xs: _sd(_nums(xs, 2, "stats.stdev: >=2 numbers required")),
    percentile=lambda xs, p: _pct(_nums(xs, 1, "stats.percentile: non-empty numeric list required"), _num(p)))
# finance
def _ema_list(xs, win):
    k, out = 2.0 / (win + 1), [xs[0]]
    for x in xs[1:]: out.append(x * k + out[-1] * (1.0 - k))
    return out
def _max_dd(xs):
    pk, dd = xs[0], 0.0
    for x in xs:
        pk = max(pk, x)
        if pk > 0: dd = max(dd, (pk - x) / pk)
    return dd
def _solve_rate(cfs, times, name):
    if not (any([c > 0 for c in cfs]) and any([c < 0 for c in cfs])): fail(name + ": cashflows must change sign")
    def ev(r):
        if r <= -1.0: return None, None
        npv, dnpv = 0.0, 0.0
        for cf, t in zip(cfs, times):
            den = math.pow(1.0 + r, t)
            if _bad(den) or den == 0: return None, None
            npv += cf / den
            if t != 0: dnpv -= t * cf / (den * (1.0 + r))
        return (None, None) if _bad(npv) or _bad(dnpv) else (npv, dnpv)
    for r in (0.1, 0.0, 0.5, -0.3):
        for _ in range(80):
            npv, dnpv = ev(r)
            if npv == None: break
            if abs(npv) < 1e-8: return r
            if abs(dnpv) < 1e-12: break
            r = max(-0.999, min(1000.0, r - max(-1.0, min(1.0, npv / dnpv))))
    grid = (-0.99, -0.9, -0.7, -0.5, -0.2, 0.0, 0.1, 0.3, 0.8, 2.0, 5.0, 20.0, 100.0)
    for lo, hi in zip(grid, grid[1:]):
        flo, fhi = ev(lo)[0], ev(hi)[0]
        if flo == None or fhi == None: continue
        if flo == 0 or fhi == 0: return lo if flo == 0 else hi
        if (flo < 0) == (fhi < 0): continue
        for _ in range(120):
            mid = 0.5 * (lo + hi)
            fm = ev(mid)[0]
            if fm == None: break
            if abs(fm) < 1e-8 or (hi - lo) < 1e-10: return mid
            if (flo < 0) == (fm < 0): lo, flo = mid, fm
            else: hi = mid
        return 0.5 * (lo + hi)
    fail(name + ": failed to converge on a valid rate")
def _pmt(rate, nper, pv):
    r, n, p = _num(rate), _num(nper), _num(pv)
    if n <= 0: fail("finance.pmt: nper must be > 0")
    return -p / n if r == 0 else -p * r * math.pow(1.0 + r, n) / (math.pow(1.0 + r, n) - 1.0)
def _xirr(cfs, dates):
    c = _nums(cfs, 2, "finance.xirr: >=2 cashflows required")
    if type(dates) not in ("list", "tuple") or len(dates) != len(c): fail("finance.xirr: dates length mismatch")
    p = [time.parse_time(_s(d).strip(), "2006-01-02") for d in dates]
    return _solve_rate(c, [(d - p[0]).hours / (24.0 * 365.0) for d in p], "finance.xirr")
def _cagr(start, end, years):
    s, e, y = _num(start), _num(end), _num(years)
    return math.pow(e / s, 1.0 / y) - 1.0 if min(s, e, y) > 0 else fail("finance.cagr: start, end, and years must be > 0")
def _dca(prices, amount):
    ps, amt = _nums(prices, 1, "finance.dca: non-empty price series required"), _num(amount, "finance.dca: positive amount required")
    if amt <= 0 or any([p <= 0 for p in ps]): fail("finance.dca: amount and prices must be > 0")
    sh, vals = 0.0, []
    for p in ps:
        sh += amt / p
        vals.append(sh * p)
    inv, fv = amt * len(ps), vals[-1]
    return {"total_invested": inv, "shares": sh, "final_value": fv, "avg_cost": inv / sh, "total_return": (fv - inv) / inv, "max_drawdown": _max_dd(vals)}
def _volatility(prices, annualize=252):
    ps = _nums(prices, 3, "finance.volatility: >=3 prices required")
    if any([p <= 0 for p in ps]): fail("finance.volatility: prices must be > 0")
    return _sd([math.log(b / a) for a, b in zip(ps, ps[1:])]) * math.sqrt(_opt(annualize, 252, True))
def _risk_ratio(returns, rf, annualize, downside, name):
    rs, ann = _nums(returns, 2, name + ": >=2 period returns required"), _opt(annualize, 252, True)
    ex = [r - _opt(rf, 0) / ann for r in rs]
    den = math.sqrt(_sum([x * x for x in ex if x < 0]) / len(rs)) if downside else _sd(ex)
    return 0.0 if den == 0 else (_sum(ex) / len(rs)) / den * math.sqrt(ann)
def _sma(prices, window):
    ps, out, acc = _wnums(prices, window, window, "finance.sma: valid price list with len >= window required"), [], 0.0
    for i, p in enumerate(ps):
        acc += p - (ps[i - window] if i >= window else 0.0)
        if i + 1 >= window: out.append(acc / window)
    return out
def _rsi(prices, period=14):
    ps, ag, al = _wnums(prices, period, period + 1, "finance.rsi: len(prices) must be > period"), 0.0, 0.0
    for i in range(1, len(ps)):
        d = ps[i] - ps[i - 1]
        g, l = max(d, 0.0), max(-d, 0.0)
        ag, al = (ag + g, al + l) if i <= period else ((ag * (period - 1) + g) / period, (al * (period - 1) + l) / period)
        if i == period: ag, al = ag / period, al / period
    return 100.0 if al == 0 else 100.0 - 100.0 / (1.0 + ag / al)
def _macd(prices, fast=12, slow=26, signal=9):
    if any([type(p) != "int" or p < 1 for p in (fast, slow, signal)]): fail("finance.macd: positive periods required")
    ps = _nums(prices, 2, "finance.macd: >=2 prices required")
    dif = [a - b for a, b in zip(_ema_list(ps, fast), _ema_list(ps, slow))]
    dea = _ema_list(dif, signal)[-1]
    return {"dif": dif[-1], "dea": dea, "hist": 2.0 * (dif[-1] - dea)}
def _bollinger(prices, window=20, k=2.0):
    tail = _wnums(prices, window, window, "finance.bollinger: len(prices) must be >= window (>=2)", 2)[-window:]
    mid, band = _sum(tail) / window, _opt(k, 2.0, True) * _sd(tail, 0)
    return {"upper": mid + band, "mid": mid, "lower": mid - band, "bandwidth": (2.0 * band) / mid if mid != 0 else 0.0}
def _bs_option(S, K, T, r, sigma, kind="call"):
    Sv, Kv, Tv, rv, sig = [_num(v, "finance.bs_option: S, K, T, r, sigma must be numeric") for v in (S, K, T, r, sigma)]
    if type(kind) != "string" or min(Sv, Kv, Tv, sig) <= 0: fail("finance.bs_option: invalid inputs")
    sqT = math.sqrt(Tv)
    d1 = (math.log(Sv / Kv) + (rv + 0.5 * sig * sig) * Tv) / (sig * sqT)
    d2, pdf1, disc, s = d1 - sig * sqT, math.exp(-0.5 * d1 * d1) / _SQRT2PI, math.exp(-rv * Tv), -1.0 if kind.strip().lower() == "put" else 1.0
    a, b = _cdf(s * d1), _cdf(s * d2)
    return {"price": s * (Sv * a - Kv * disc * b), "delta": a if s > 0 else _cdf(d1) - 1.0,
            "gamma": pdf1 / (Sv * sig * sqT), "theta": (-Sv * pdf1 * sig / (2.0 * sqT) - s * rv * Kv * disc * b) / 365.0,
            "vega": Sv * pdf1 * sqT / 100.0, "rho": s * Kv * Tv * disc * b / 100.0}
finance = module("finance", pmt=_pmt, xirr=_xirr, cagr=_cagr, dca=_dca,
    volatility=_volatility, sma=_sma, rsi=_rsi, macd=_macd, bollinger=_bollinger, bs_option=_bs_option,
    npv=lambda rate, cfs: _sum([c / math.pow(1.0 + _num(rate), i) for i, c in enumerate(_nums(cfs, 0, "finance.npv: numeric cashflows required"))]),
    irr=lambda cfs: _solve_rate(_nums(cfs, 2, "finance.irr: >=2 cashflows required"), [float(i) for i in range(len(cfs))], "finance.irr"),
    drawdown=lambda prices: _max_dd(_nums(prices, 1, "finance.drawdown: non-empty price series required")),
    ema=lambda prices, window: _ema_list(_wnums(prices, window, 1, "finance.ema: non-empty price list and positive window required"), window),
    sharpe=lambda returns, rf=0, annualize=252: _risk_ratio(returns, rf, annualize, False, "finance.sharpe"),
    sortino=lambda returns, rf=0, annualize=252: _risk_ratio(returns, rf, annualize, True, "finance.sortino"))
# chart normalizers
_CARD_HDR = ("heading", "title", "name", "label", "header")
_CARD_ITM = ("items", "body", "content", "text", "lines", "points", "bullets", "desc", "description", "details")
_NODE_SPEC = {"sub": ("sub", "subtitle", "desc", "note"), "shape": ("shape", "type", "kind"), "group": ("group", "subgraph", "layer", "cluster")}
_EDGE_SPEC = {"from": ("from", "src", "source", "u"), "to": ("to", "dst", "target", "v"), "label": ("label", "text", "name"), "style": ("style", "kind")}
_TL_SPEC = {"date": ("date", "time", "when", "year", "label"), "title": ("title", "event", "heading", "name"), "desc": ("desc", "description", "body", "detail", "content", "text")}
def _chk_kw(fn, kw, allowed, u=""):
    for k in kw:
        if k not in allowed: fail("%s: unexpected keyword argument %r%s" % (fn, k, u))
def _chk_str(fn, _u="", **kw):
    for name, v in kw.items():
        if type(v) != "string": fail("%s: %s must be string%s" % (fn, name, _u))
def _card_items(v): return [ln.strip() for ln in (v.split("\n") if type(v) == "string" else _strs(v)) if ln.strip()]
def _mk_candle(it):
    if type(it) == "dict":
        lbl, vol = _pick(it, ("label", "date", "time", "x")), _pick(it, ("volume", "vol", "v"))
        vals = [_pick(it, ks) for ks in (("open", "o"), ("high", "h"), ("low", "l"), ("close", "c"))]
    elif _is_seq(it) and len(it) >= 5: lbl, vals, vol = it[0], it[1:5], it[5] if len(it) >= 6 else 0.0
    else: return None
    o, h, l, c = [_num(x, "chart.kline: candle requires numeric open, high, low, close") for x in vals]
    return {"label": _s(lbl), "open": o, "high": h, "low": l, "close": c, "volume": _opt(vol, 0.0)}
def _tree_node(v):
    if type(v) == "string": return {"label": v.strip(), "sub": "", "children": []}, []
    if type(v) in ("list", "tuple"):
        if not v: fail("chart.tree: node list must be non-empty")
        sub, ch = (v[1], []) if len(v) >= 2 and type(v[1]) == "string" else ("", v[1] if len(v) >= 2 and _is_seq(v[1]) else [])
        return {"label": _s(v[0]), "sub": sub, "children": []}, ch
    if type(v) != "dict": fail("chart.tree: node must be dict or string")
    lbl = _ps(v, ("label", "name", "title", "text", "heading"))
    if not lbl.strip(): fail("chart.tree: node dict requires non-empty 'label'")
    sv, cv = _pick(v, ("sub", "subtitle", "desc", "description", "members", "note", "detail", "role")), _pick(v, ("children", "nodes", "items", "subs", "branches"))
    if cv != None and not _is_seq(cv): fail("chart.tree: children must be a list")
    sub = sv if type(sv) == "string" else (" · ".join(_strs(sv)) if _is_seq(sv) else _s(sv))
    return {"label": lbl, "sub": sub, "children": []}, (cv or [])
def _make_chart(_go_render):
    def _render(kind, payload): return _go_render(kind, json.encode(payload))
    def _mk_series(kind):
        def fn(title, labels=None, data=None, x=None, dates=None, y=None, values=None, series=None):
            _chk_str("chart." + kind, title=title)
            lbls, dat = _first(labels, x, dates), _req(_first(data, y, values, series), "chart.%s: missing required argument 'data'" % kind)
            if type(dat) == "dict": ser = [{"name": _s(k), "values": dat[k]} for k in sorted(dat.keys())]
            elif _is_seq(dat) and dat and type(dat[0]) == "dict":
                ser = [{"name": _ps(d, ("name", "label", "title")), "values": _req(_pick(d, ("values", "data", "y")), "series dict missing 'values' key")}
                       if type(d) == "dict" else fail("expected series dict at index %d" % i) for i, d in enumerate(dat)]
            elif _is_seq(dat): ser = [{"name": "Value", "values": dat}]
            else: fail("expected iterable, got " + type(dat))
            return _render(kind, {"title": title, "labels": _strs(lbls), "series": ser})
        return fn
    def _pie(title, labels, values=None, data=None):
        _chk_str("chart.pie", title=title)
        return _render("pie", {"title": title, "labels": _strs(labels), "values": _req(_first(values, data), "chart.pie: missing required argument 'values'")})
    def _kline(title, candles=None, subtitle="", labels=None, dates=None, open=None, o=None, high=None, h=None, low=None, l=None, close=None, c=None, volume=None, vol=None, v=None):
        _chk_str("chart.kline", title=title, subtitle=subtitle)
        if candles != None:
            out = [x for x in [_mk_candle(it) for it in _req_seq(candles, "chart.kline: candles must be a list")] if x]
            if not out: fail("chart.kline: candles must contain at least one valid entry")
        else:
            cols = (_first(open, o), _first(high, h), _first(low, l), _first(close, c))
            if None in cols: fail("chart.kline: provide candles or columnar open/high/low/close")
            os, hs, ls, cs = [_nums(x, 0, "chart.kline: " + n) for x, n in zip(cols, ("open", "high", "low", "close"))]
            n = len(os)
            if n == 0 or len(hs) != n or len(ls) != n or len(cs) != n: fail("chart.kline: OHLC lists must be non-empty and equal length")
            lbls, vs = _strs(_first(labels, dates)), _first(volume, vol, v)
            vs = _nums(vs, 0, "chart.kline: volume") if vs != None else []
            out = [{"label": lbls[i] if i < len(lbls) and lbls[i] else str(i + 1), "open": os[i], "high": hs[i], "low": ls[i], "close": cs[i], "volume": vs[i] if i < len(vs) else 0.0} for i in range(n)]
        return _render("kline", {"title": title, "subtitle": subtitle, "candles": out})
    def _table(*args, **kw):
        u = ' (usage: chart.table(title="标题", headers=["列1","列2"], rows=[["a","b"]]))'
        _chk_kw("chart.table", kw, ("title", "headers", "rows", "subtitle", "highlight_col", "columns", "cols", "data"), u)
        title, subtitle, hcol = kw.get("title", ""), kw.get("subtitle", ""), kw.get("highlight_col", -1)
        hdrs, rows = _first(kw.get("headers"), kw.get("columns"), kw.get("cols")), _first(kw.get("rows"), kw.get("data"))
        if args:
            if type(args[0]) == "string":
                if len(args) > 5 or "title" in kw: fail("chart.table: invalid positional arguments" + u)
                title, hdrs, rows, subtitle, hcol = _pos_fill(args, (title, hdrs, rows, subtitle, hcol))
            elif len(args) == 1:
                if hdrs != None and rows == None: rows = args[0]
                elif rows != None and hdrs == None: hdrs = args[0]
                elif _is_mat(args[0]) and len(args[0]) >= 2: hdrs, rows = args[0][0], args[0][1:]
            elif len(args) == 2 and type(args[1]) == "string":
                if "title" not in kw: title = args[1]
                if rows == None and (hdrs != None or _is_mat(args[0])): rows = args[0]
                else: hdrs = args[0]
            elif len(args) == 2: hdrs, rows = (args[1], args[0]) if _is_mat(args[0]) and not _is_mat(args[1]) else (args[0], args[1])
            elif len(args) == 3 and type(args[2]) == "string" and "title" not in kw: hdrs, rows, title = args[0], args[1], args[2]
            else: fail("chart.table: invalid positional arguments" + u)
        _chk_str("chart.table", _u=u, title=title, subtitle=subtitle)
        if type(hcol) != "int": fail("chart.table: highlight_col must be int" + u)
        if hdrs == None or rows == None: fail("chart.table: requires 'headers' and 'rows'" + u)
        return _render("table", {"title": title, "subtitle": subtitle, "headers": _strs(hdrs), "rows": [_strs(r) for r in _req_seq(rows, "chart.table: rows must be a list of lists")], "highlightCol": hcol})
    def _card(*args, **kw):
        u = ' (usage: chart.card(title="标题", sections=[{"heading":"小节","items":["要点1"]}]))'
        _chk_kw("chart.card", kw, ("title", "sections", "subtitle", "footer", "items", "data"), u)
        title, subtitle, footer, secs = kw.get("title", ""), kw.get("subtitle", ""), kw.get("footer", ""), _first(kw.get("sections"), kw.get("items"), kw.get("data"))
        if args:
            if type(args[0]) == "string":
                if len(args) > 4 or "title" in kw: fail("chart.card: invalid positional arguments" + u)
                title, secs, subtitle, footer = _pos_fill(args, (title, secs, subtitle, footer))
            elif secs == None:
                secs = args[0]
                if len(args) >= 2 and type(args[1]) == "string":
                    if "title" not in kw: title = args[1]
                    elif "subtitle" not in kw: subtitle = args[1]
            else: fail("chart.card: unexpected positional argument" + u)
        _chk_str("chart.card", _u=u, title=title, subtitle=subtitle, footer=footer)
        out = []
        for it in _req_seq(_req(secs, "chart.card: requires 'sections'" + u), "chart.card: sections must be a list"):
            if type(it) == "dict":
                iv = _pick(it, _CARD_ITM)
                its = _card_items(iv) if iv != None else []
                if not its:
                    unk = sorted([k for k in it if k not in _CARD_HDR and k not in _CARD_ITM])
                    if unk: fail("chart.card: unrecognized section key(s) %s; use {'heading': '...', 'items': ['...']}" % str(unk))
                out.append({"heading": _ps(it, _CARD_HDR), "items": its})
            elif _is_seq(it) and len(it) >= 2: out.append({"heading": _s(it[0]), "items": _card_items(it[1])})
            else: fail("chart.card: invalid section type " + type(it))
        if not out: fail("chart.card: sections must be non-empty")
        if not any([s["items"] for s in out]): fail("chart.card: all sections have empty items; provide non-empty 'items' list (or 'body' text)")
        return _render("card", {"title": title, "subtitle": subtitle, "sections": out, "footer": footer})
    def _tree(title, root=None, subtitle="", tree=None, data=None):
        _chk_str("chart.tree", title=title, subtitle=subtitle)
        rnode, rch = _tree_node(_req(_first(root, tree, data), "chart.tree: missing required argument 'root'"))
        stack = [(rnode, rch, 1)]
        while stack:
            parent, children, depth = stack.pop()
            if depth > 8: continue
            for cn, cch in [_tree_node(c) for c in children]:
                parent["children"].append(cn)
                if cch: stack.append((cn, cch, depth + 1))
        return _render("tree", {"title": title, "subtitle": subtitle, "root": rnode})
    def _flow(title, nodes=None, edges=None, direction="TB", subtitle=""):
        _chk_str("chart.flow", title=title, direction=direction, subtitle=subtitle)
        nn, ee = [], []
        for it in (_req_seq(nodes, "chart.flow: nodes must be a list") if nodes != None else []):
            if type(it) == "string" and it.strip(): nn.append({"id": it.strip(), "label": it.strip()})
            elif type(it) == "dict":
                nid, lbl, n = _ps(it, ("id", "key", "name")), _ps(it, ("label", "title", "text", "name")), _pmap(it, _NODE_SPEC)
                nn.append(dict(n, id=nid or lbl, label=lbl or nid, shape=n["shape"].lower()))
            elif _is_seq(it) and len(it) >= 2: nn.append({"id": _s(it[0]), "label": _s(it[1]), "shape": _at(it, 2).lower(), "group": _at(it, 3)})
        for it in (_req_seq(edges, "chart.flow: edges must be a list") if edges != None else []):
            e = _pmap(it, _EDGE_SPEC) if type(it) == "dict" else ({"from": _s(it[0]), "to": _s(it[1]), "label": _at(it, 2), "style": _at(it, 3)} if _is_seq(it) and len(it) >= 2 else None)
            if e and e["from"] and e["to"]: ee.append(dict(e, style=e["style"].lower()))
        return _render("flow", {"title": title, "subtitle": subtitle, "direction": direction, "nodes": nn, "edges": ee})
    def _mermaid(code, title="", subtitle=""):
        _chk_str("chart.mermaid", code=code, title=title, subtitle=subtitle)
        return _render("mermaid", {"code": code, "title": title, "subtitle": subtitle})
    def _timeline(title, events=None, subtitle="", items=None):
        _chk_str("chart.timeline", title=title, subtitle=subtitle)
        evs = _req_seq(_req(_first(events, items), "chart.timeline: missing required argument 'events'"), "chart.timeline: events must be a list")
        out = [_pmap(it, _TL_SPEC) if type(it) == "dict" else {"date": _s(it[0]), "title": _s(it[1]), "desc": _at(it, 2)}
               for it in evs if type(it) == "dict" or (_is_seq(it) and len(it) >= 2)]
        if not out: fail("chart.timeline: events must be non-empty")
        return _render("timeline", {"title": title, "subtitle": subtitle, "events": out})
    def _itinerary(title, days=None, subtitle="", checklist=None, footer=""):
        _chk_str("chart.itinerary", title=title, subtitle=subtitle, footer=footer)
        ds = _req_seq(_req(days, "chart.itinerary: missing required argument 'days'"), "chart.itinerary: days must be a list")
        out_days = []
        for d in ds:
            if type(d) != "dict": fail("chart.itinerary: each day must be a dict")
            items = []
            for it in _req_seq(_pick(d, ("items", "stops", "spots")) or [], "chart.itinerary: day.items must be a list"):
                if type(it) == "string" and it.strip(): items.append({"name": it.strip()})
                elif type(it) == "dict":
                    items.append({
                        "time": _ps(it, ("time", "slot", "when")),
                        "name": _ps(it, ("name", "title", "place", "spot")),
                        "desc": _ps(it, ("desc", "description", "note", "detail")),
                        "transit": _ps(it, ("transit", "move", "transport")),
                        "cost": _ps(it, ("cost", "budget", "price")),
                        "area": _ps(it, ("area", "district", "zone")),
                        "tag": _ps(it, ("tag", "kind", "label")),
                        "book": bool(it.get("book", False)),
                        "rain_alt": _ps(it, ("rain_alt", "rain", "indoor_alt")),
                        "lat": _opt(it.get("lat"), 0.0),
                        "lon": _opt(it.get("lon"), 0.0),
                    })
            if items:
                out_days.append({
                    "label": _ps(d, ("label", "day", "title", "heading")),
                    "area": _ps(d, ("area", "district", "zone")),
                    "weather": _ps(d, ("weather", "climate")),
                    "budget": _ps(d, ("budget", "cost")),
                    "items": items,
                })
        if not out_days: fail("chart.itinerary: days must contain at least one item")
        return _render("itinerary", {"title": title, "subtitle": subtitle, "days": out_days, "checklist": _strs(checklist) if checklist != None else [], "footer": footer})
    def _route_map(title, stops=None, hotel=None, subtitle="", footer=""):
        _chk_str("chart.route_map", title=title, subtitle=subtitle, footer=footer)
        ss = _req_seq(_req(stops, "chart.route_map: missing required argument 'stops'"), "chart.route_map: stops must be a list")
        out_stops = []
        for s in ss:
            if type(s) != "dict": fail("chart.route_map: each stop must be a dict with name/lat/lon")
            out_stops.append({
                "day": int(_opt(s.get("day"), 1)),
                "order": int(_opt(s.get("order"), 0)),
                "name": _ps(s, ("name", "title", "label", "place")),
                "lat": _num(_req(s.get("lat"), "chart.route_map: stop missing 'lat'")),
                "lon": _num(_req(s.get("lon"), "chart.route_map: stop missing 'lon'")),
                "area": _ps(s, ("area", "district")),
                "type": _ps(s, ("type", "kind")),
            })
        h_obj = None
        if hotel != None:
            if type(hotel) != "dict": fail("chart.route_map: hotel must be a dict with name/lat/lon")
            h_obj = {"name": _ps(hotel, ("name", "title", "label")), "lat": _num(hotel.get("lat")), "lon": _num(hotel.get("lon"))}
        return _render("route_map", {"title": title, "subtitle": subtitle, "stops": out_stops, "hotel": h_obj, "footer": footer})
    return module("chart", line=_mk_series("line"), bar=_mk_series("bar"), scatter=_mk_series("scatter"),
        pie=_pie, kline=_kline, compare=_mk_series("compare"), table=_table, card=_card,
        itinerary=_itinerary, route_map=_route_map,
        tree=_tree, org=_tree, flow=_flow, mermaid=_mermaid, timeline=_timeline)
`
