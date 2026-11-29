package tool

import (
	"bytes"
	"context"
	"image/png"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestDiagramTreeFlowMermaidTimeline(t *testing.T) {
	fontPath := filepath.Join("..", "..", "assets", "fonts", "NotoSansSC-Regular.ttf")
	ct := NewComputeTool(fontPath, 500000, 3)

	// 1. chart.org / chart.tree (including vertical leaf stacking when >=5 pure leaves).
	resTree, err := ct.Execute(context.Background(), ToolContext{}, ComputeArgs{
		Code: `
chart.org(
    title="示例组织架构图",
    subtitle="分层树 + 多叶自动纵向折叠",
    root={
        "label": "核心决策层",
        "sub": "战略与资源统筹",
        "children": [
            {
                "label": "技术研发部",
                "sub": "核心系统",
                "children": [
                    {"label": "后端引擎", "sub": "Go / SQLite"},
                    {"label": "推理网关", "sub": "LLM / Embed"},
                ]
            },
            {
                "label": "产品运营部",
                "sub": "多端协作",
                "children": ["增长组", "内容组", "活动组", "社区组", "客服组"]
            },
            {
                "label": "风控法务部",
                "sub": "合规与安全"
            }
        ]
    }
)
`,
	})
	if err != nil {
		t.Fatalf("chart.org failed: %v", err)
	}
	if len(resTree.DirectMedia) != 1 || resTree.DirectMedia[0].Filename != "tree.png" {
		t.Fatalf("expected tree.png, got %+v", resTree.DirectMedia)
	}
	if !strings.Contains(resTree.TextForLLM, "11 nodes") {
		t.Fatalf("unexpected tree receipt: %q", resTree.TextForLLM)
	}
	verifyPNGNonEmpty(t, resTree.DirectMedia[0].Data, 700, 300)

	// 2. chart.flow (TB with groups, shapes, edge labels, and cycle safety).
	resFlow, err := ct.Execute(context.Background(), ToolContext{}, ComputeArgs{
		Code: `
chart.flow(
    title="系统架构与请求流转",
    subtitle="分组容器 + 多形态节点 + 循环回边保护",
    direction="LR",
    nodes=[
        {"id": "U", "label": "群聊消息", "shape": "pill"},
        {"id": "G", "label": "策略门控", "sub": "expr 规则", "shape": "diamond", "group": "接入层"},
        {"id": "R", "label": "Room Actor", "sub": "单协程串行", "shape": "rect", "group": "核心层"},
        {"id": "M", "label": "记忆检索", "sub": "FTS5 + 向量", "shape": "rounded", "group": "核心层"},
        {"id": "L", "label": "主模型推理", "sub": "自动容灾", "shape": "rounded", "group": "推理层"},
        {"id": "O", "label": "分段气泡发送", "shape": "pill"},
    ],
    edges=[
        ["U", "G", "收包"],
        ["G", "R", "命中触发"],
        ["R", "M", "按需回忆", "dashed"],
        ["R", "L", "组装帧", "thick"],
        ["M", "L", "注入上下文"],
        ["L", "O", "输出"],
        ["O", "R", "续聊回环", "dashed"],
    ]
)
`,
	})
	if err != nil {
		t.Fatalf("chart.flow failed: %v", err)
	}
	if len(resFlow.DirectMedia) != 1 || resFlow.DirectMedia[0].Filename != "flow.png" {
		t.Fatalf("expected flow.png, got %+v", resFlow.DirectMedia)
	}
	verifyPNGNonEmpty(t, resFlow.DirectMedia[0].Data, 700, 250)

	// 3. chart.mermaid (flowchart TD + pie + timeline).
	resMermaid, err := ct.Execute(context.Background(), ToolContext{}, ComputeArgs{
		Code: `
chart.mermaid(
    title="交易决策流程（Mermaid 渲染）",
    code="""
graph TD
    A([现价 60,052]) --> B{1h 收盘站上 61,098?}
    B -->|是| C[撤掉 60,300 空单]
    B -->|否| D[继续持有委托]
    D --> E{回抽到 60,300 成交?}
    E -->|成交| F[止损 61,450<br/>止盈 57,400]
    E -->|不成交| G([等下一根 1h])
"""
)
chart.mermaid(
    code="""
pie title 资金仓位分配
    "现金储备" : 65
    "核心多头" : 25
    "机动对冲" : 10
"""
)
`,
	})
	if err != nil {
		t.Fatalf("chart.mermaid failed: %v", err)
	}
	if len(resMermaid.DirectMedia) != 2 {
		t.Fatalf("expected 2 mermaid PNGs, got %d", len(resMermaid.DirectMedia))
	}
	for _, dm := range resMermaid.DirectMedia {
		verifyPNGNonEmpty(t, dm.Data, 600, 300)
	}

	// 4. chart.timeline
	resTL, err := ct.Execute(context.Background(), ToolContext{}, ComputeArgs{
		Code: `
chart.timeline(
    title="项目里程碑时间线",
    subtitle="纯 Go 零外部依赖渲染",
    events=[
        {"date": "Phase 1", "title": "核心骨架上线", "desc": "完成 OneBot 接入、KV 帧缓存与 SQLite 双池存储"},
        {"date": "Phase 2", "title": "记忆与表情引擎", "desc": "上线 L0/L1/L2 记忆蒸馏与双向量表情检索"},
        {"date": "Phase 3", "title": "结构图能力升级", "desc": "内置组织架构图、流程图、Mermaid 子集与时间线渲染"},
    ]
)
`,
	})
	if err != nil {
		t.Fatalf("chart.timeline failed: %v", err)
	}
	if len(resTL.DirectMedia) != 1 || resTL.DirectMedia[0].Filename != "timeline.png" {
		t.Fatalf("expected timeline.png, got %+v", resTL.DirectMedia)
	}
	verifyPNGNonEmpty(t, resTL.DirectMedia[0].Data, 700, 300)

	// Optional visual inspection dump when FATFISH_PREVIEW_DIR is set.
	if dumpDir := os.Getenv("FATFISH_PREVIEW_DIR"); dumpDir != "" {
		_ = os.MkdirAll(dumpDir, 0755)
		_ = os.WriteFile(filepath.Join(dumpDir, "tree.png"), resTree.DirectMedia[0].Data, 0644)
		_ = os.WriteFile(filepath.Join(dumpDir, "flow.png"), resFlow.DirectMedia[0].Data, 0644)
		_ = os.WriteFile(filepath.Join(dumpDir, "mermaid_flow.png"), resMermaid.DirectMedia[0].Data, 0644)
		_ = os.WriteFile(filepath.Join(dumpDir, "mermaid_pie.png"), resMermaid.DirectMedia[1].Data, 0644)
		_ = os.WriteFile(filepath.Join(dumpDir, "timeline.png"), resTL.DirectMedia[0].Data, 0644)
	}
}

func TestMermaidErrorsAndSubgraph(t *testing.T) {
	pm, err := ParseMermaid(`
flowchart LR
    subgraph Frontend [前端]
        A[Web UI] --> B[API Client]
    end
    subgraph Backend [后端]
        C[Gateway] -.鉴权.-> D((Auth))
        C ==> E[Worker]
    end
    B --> C
`)
	if err != nil {
		t.Fatalf("ParseMermaid subgraph failed: %v", err)
	}
	if pm.direction != "LR" || len(pm.nodes) != 5 || len(pm.edges) != 4 {
		t.Fatalf("unexpected mermaid parse result: dir=%s nodes=%d edges=%d", pm.direction, len(pm.nodes), len(pm.edges))
	}
	// Unsupported header must fail cleanly.
	if _, err := ParseMermaid("gantt\n    title demo"); err == nil {
		t.Fatal("expected unsupported mermaid diagram type error")
	}
}

func verifyPNGNonEmpty(t *testing.T, data []byte, minW, minH int) {
	t.Helper()
	img, err := png.Decode(bytes.NewReader(data))
	if err != nil {
		t.Fatalf("invalid PNG: %v", err)
	}
	b := img.Bounds()
	if b.Dx() < minW || b.Dy() < minH {
		t.Fatalf("PNG dimensions too small: got %dx%d, want >= %dx%d", b.Dx(), b.Dy(), minW, minH)
	}
}
