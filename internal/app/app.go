package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/iMMIQ/fatfish/internal/agent"
	"github.com/iMMIQ/fatfish/internal/billing"
	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/console"
	"github.com/iMMIQ/fatfish/internal/cron"
	"github.com/iMMIQ/fatfish/internal/frame"
	"github.com/iMMIQ/fatfish/internal/gazette"
	"github.com/iMMIQ/fatfish/internal/infer"
	"github.com/iMMIQ/fatfish/internal/kb"
	"github.com/iMMIQ/fatfish/internal/market"
	"github.com/iMMIQ/fatfish/internal/memory"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/parser"
	"github.com/iMMIQ/fatfish/internal/policy"
	"github.com/iMMIQ/fatfish/internal/room"
	"github.com/iMMIQ/fatfish/internal/steam"
	"github.com/iMMIQ/fatfish/internal/sticker"
	"github.com/iMMIQ/fatfish/internal/store"
	"github.com/iMMIQ/fatfish/internal/tool"
	"github.com/iMMIQ/fatfish/internal/trading"
	"github.com/iMMIQ/fatfish/internal/transport"
	"github.com/iMMIQ/fatfish/internal/transport/onebot"
	"github.com/iMMIQ/fatfish/internal/travel"
	"github.com/iMMIQ/fatfish/internal/util"
)

// App wires all fatfish subsystems together and manages lifecycle, hot-reload, and graceful drain.
type App struct {
	Config   *config.Manager
	Store    *store.Store
	Policy   *policy.Engine
	Hub      *infer.Hub
	Frames   *frame.Builder
	Memory   *memory.Service
	Stickers *sticker.Engine
	Travel   *travel.Service
	Trading  *trading.Service
	Gazette  *gazette.Service
	Steam    *steam.Service
	KB       *kb.Service
	Billing  *billing.Service
	Registry *tool.Registry
	MCP      *tool.MCPBridge
	Runner   *agent.Runner
	Sched    *cron.Scheduler
	Rooms    *room.Manager
	Trans    transport.Transport
	Console  *console.Server
	Logs     *console.LogBroadcaster
	Logger   *slog.Logger
	Compute  *tool.ComputeTool

	inferErrCh   chan model.InferError
	inferErrDone chan struct{}
	inferErrOnce sync.Once
}

// New initializes all subsystems from configPath without starting background loops yet.
func New(configPath string, enableTransport bool) (*App, error) {
	a := &App{Logs: console.NewLogBroadcaster(os.Stdout, slog.LevelInfo, 300)}
	a.Logger = slog.New(a.Logs)
	ok := false
	defer func() {
		if !ok {
			a.Close()
		}
	}()

	var err error
	if a.Config, err = config.NewManager(configPath, policy.ValidateConfig); err != nil {
		return nil, err
	}
	cfg := a.Config.Get()
	tok, generated, err := config.EnsureConsoleToken(cfg)
	if err != nil {
		return nil, fmt.Errorf("app: console token: %w", err)
	}
	if generated {
		a.Logger.Info("generated console token", "path", cfg.DataDir+"/.console_token")
	}
	if a.Store, err = store.Open(cfg.DataDir, cfg.Frame.ImageMaxDim, cfg.Frame.MaxImageMiB); err != nil {
		return nil, err
	}
	if a.Policy, err = policy.NewEngine(cfg.Policy); err != nil {
		return nil, err
	}

	a.Hub = infer.NewHub(cfg.Models)
	a.Hub.SetLogger(a.Logger)
	a.inferErrCh = make(chan model.InferError, 64)
	a.inferErrDone = make(chan struct{})
	go func() {
		defer close(a.inferErrDone)
		for ev := range a.inferErrCh {
			c, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			_ = a.Store.RecordInferError(c, ev)
			cancel()
		}
	}()
	a.Hub.SetErrorSink(func(ev infer.ErrorEvent) {
		select {
		case a.inferErrCh <- model.InferError{
			Role: ev.Role, ModelID: ev.ModelID, StatusCode: ev.StatusCode,
			ErrKind: ev.ErrKind, ErrText: ev.ErrText, FallbackUsed: ev.FallbackUsed,
			LatencyMs: ev.LatencyMs, CreatedAt: ev.CreatedAt,
		}:
		default:
		}
	})
	a.Billing = billing.NewService(a.Store, cfg.Billing, cfg.Models, cfg.Location(), a.Logger)
	a.Hub.SetUsageSink(a.Billing.Record)
	a.Frames = frame.NewBuilder(a.Store, cfg.Frame)
	a.Memory = memory.NewService(a.Store, a.Hub, cfg.Models.Embed.Dim, a.Logger)
	a.Memory.SetIgnoredBots(cfg.Policy.IgnoredBots)
	a.Memory.SetEpisodeCenterAlpha(cfg.Frame.EpisodeCenterAlpha)
	a.Memory.SetLocation(cfg.Location())
	a.Stickers = sticker.NewEngine(a.Store, a.Hub, cfg.Sticker, cfg.Models.Embed.Dim, a.Logger)
	a.Travel = travel.NewService(a.Store, a.Hub, cfg.Travel, cfg.Location(), cfg.PersonaText, cfg.Tools.ChartFontPath, cfg.Tools.SSRFAllowHosts, a.Logger)
	a.Travel.SetSearchModel(cfg.Tools.GoogleSearchModel)
	a.Travel.SetDisableLiveBuzz(!cfg.Travel.IsLiveBuzzEnabled())
	if cfg.KB.Enabled && cfg.KB.Path != "" {
		a.KB = kb.NewService(cfg.KB.Path, a.Hub, a.Logger)
		if !a.KB.Enabled() {
			a.Logger.Warn("kb enabled but file not found yet (will auto-mount on arrival)", "path", cfg.KB.Path)
		} else if meta, merr := a.KB.Meta(context.Background()); merr == nil {
			a.Logger.Info("mounted read-only reference kb", "path", cfg.KB.Path, "books", meta["total_books"], "chunks", meta["total_chunks"])
		}
		a.Travel.SetGuideLookup(kbGuideAdapter{svc: a.KB})
	}
	if enableTransport && (cfg.Transport.OneBot.WSListen != "" || cfg.Transport.OneBot.WSURL != "") {
		a.Trans = onebot.New(cfg.Transport.OneBot, a.Logger)
	}

	a.Registry = tool.NewRegistry(time.Duration(cfg.Tools.DefaultTimeoutSec) * time.Second)
	a.Compute = tool.NewComputeTool(cfg.Tools.ChartFontPath, cfg.Tools.StarlarkMaxSteps, cfg.Tools.StarlarkTimeoutSec)
	a.Sched = cron.NewScheduler(a.Store, a.Hub, dispatcherFunc(func(ev model.SystemTriggerEvent) {
		if a.Rooms != nil {
			a.Rooms.DispatchSystem(ev)
		}
	}), cfg.Location(), cfg.Tools.MaxSchedulesPerChannel, cfg.Tools.MinCronIntervalMinutes, cfg.Models.Embed.Dim, a.Logger)
	a.Sched.SetMediaQuotas(cfg.Frame.RoomMediaMiB, cfg.Frame.TotalMediaMiB)
	a.Sched.SetFTSRetentionDays(cfg.Frame.FTSRetentionDays)
	a.Sched.SetStickerPackDir(cfg.Sticker.PackDir)

	linkParser := parser.NewService(parser.OptionsFromConfig(cfg, a.Logger))
	a.Store.Blobs().SetAnimatedMaxFrames(cfg.Frame.AnimatedMaxFrames)
	a.Store.Blobs().SetAnimatedFallback(linkParser.AnalyzeAnimatedBytes)
	webSearchTool := tool.NewWebSearchTool(cfg.Tools.SSRFAllowHosts)
	readSourceTool := tool.NewReadSourceToolWithParser(a.Hub, cfg.Tools.SSRFAllowHosts, linkParser)
	inspectVideoTool := tool.NewInspectVideoTool(a.Store, a.Hub, linkParser, cfg.Frame.MaxInboundVideoMiB, cfg.Frame.VideoNativeURL)
	marketClient := market.NewClient(cfg.Tools.SSRFAllowHosts)
	quoteTool := tool.NewQuoteToolWithClient(marketClient, a.Compute.Renderer())
	a.Sched.SetPriceFetcher(quoteTool)
	a.Trading = trading.NewService(a.Store, a.Hub, marketClient, cfg.Trading, cfg.Location(), cfg.PersonaText, cfg.Tools.ChartFontPath, a.Logger)
	a.Travel.SetBudgetHint(a.Trading)
	a.Gazette = gazette.NewService(a.Store, a.Hub, cfg.Gazette, cfg.Location(), cfg.Tools.ChartFontPath, cfg.Policy.IgnoredBots, a.Logger)
	a.Gazette.SetBotBillProviders(a.Travel.GazetteTravelBill, a.Trading.GazetteTradingBill)
	a.Steam = steam.NewService(a.Store, cfg.Steam, cfg.Location(), cfg.Tools.ChartFontPath, cfg.Tools.SSRFAllowHosts, cfg.Tools.OverseasProxyURL, a.Logger)
	linkParser.SetSteamLookup(func(ctx context.Context, appID int64) (*parser.Result, error) {
		if a.Steam == nil || !a.Config.Get().Steam.IsEnabled() {
			return nil, errors.New("steam disabled")
		}
		ev, err := a.Steam.LookupByAppID(ctx, appID, false)
		if err != nil || ev == nil {
			return nil, err
		}
		g := ev.Game
		stats := ev.StatusLabel
		if !g.IsFree && g.FinalFen > 0 {
			if g.DiscountPct > 0 && g.InitialFen > g.FinalFen {
				stats = fmt.Sprintf("%s %s (原%s -%d%%)", ev.StatusLabel, steam.FormatYuan(g.FinalFen), steam.FormatYuan(g.InitialFen), g.DiscountPct)
			} else {
				stats = fmt.Sprintf("%s %s", ev.StatusLabel, steam.FormatYuan(g.FinalFen))
			}
		}
		if ev.EffLowFen > 0 {
			stats += " | 史低 " + steam.FormatYuan(ev.EffLowFen)
		}
		if g.ReviewTotal > 0 {
			stats += fmt.Sprintf(" | 好评 %d%% (%d篇)", g.ReviewPct, g.ReviewTotal)
		}
		res := &parser.Result{
			Platform:    "steam",
			Title:       g.NameCN,
			PublishedAt: g.ReleaseDate,
			Stats:       stats,
			Summary:     g.ShortDesc,
			RawText:     ev.TextSummary(),
			CoverURL:    g.HeaderURL,
		}
		if g.HeaderURL != "" {
			res.Images = []parser.MediaAsset{{Kind: parser.MediaImage, URL: g.HeaderURL}}
		}
		return res, nil
	})
	weatherTool := tool.NewWeatherTool(cfg.Tools.SSRFAllowHosts)
	weatherTool.SetStore(a.Store)
	weatherTool.SetAMapConfig(cfg.Tools.AMapAPIKey, "")
	weatherTool.SetUsageGuard(a.Billing)
	holidayClient := tool.NewHolidayClient(cfg.Tools.SSRFAllowHosts, cfg.Tools.HolidaysBaseURL)
	mapRouteTool := tool.NewMapRouteTool(weatherTool, cfg.Tools.SSRFAllowHosts, cfg.Tools.AMapAPIKey, cfg.Tools.OSRMBaseURL)
	mapRouteTool.UpdateExtraConfig(cfg.Tools.GooglePlacesAPIKey, cfg.Tools.OverpassBaseURL)
	mapRouteTool.SetUsageGuard(a.Billing)
	httpConfigUpdaters := []interface{ UpdateHTTPConfig([]string, string) }{webSearchTool, readSourceTool, quoteTool, weatherTool, a.Travel, a.Steam}
	if u, ok := a.Trans.(interface{ UpdateHTTPConfig([]string, string) }); ok {
		httpConfigUpdaters = append(httpConfigUpdaters, u)
		if len(cfg.Tools.SSRFAllowHosts) > 0 && cfg.Tools.OverseasProxyURL == "" {
			u.UpdateHTTPConfig(cfg.Tools.SSRFAllowHosts, "")
		}
	}
	if cfg.Tools.OverseasProxyURL != "" {
		for _, u := range httpConfigUpdaters {
			u.UpdateHTTPConfig(cfg.Tools.SSRFAllowHosts, cfg.Tools.OverseasProxyURL)
		}
	}
	interactTool := tool.NewInteractTool(a.Trans, cfg.Tools.AllowRelayChannels)

	recallTool := tool.NewRecallTool(a.Memory)
	recallTool.SetLocation(cfg.Location())
	// Register built-in tools (SPEC 10.2) + optional travel / KB tools.
	regErrs := []error{
		tool.Register[tool.RecallArgs](a.Registry, recallTool),
		tool.Register[tool.NoteArgs](a.Registry, tool.NewNoteTool(a.Store)),
		tool.Register[tool.ProfileArgs](a.Registry, tool.NewProfileTool(a.Memory, a.Store)),
		tool.Register[tool.WebSearchArgs](a.Registry, webSearchTool),
		tool.Register[tool.ReadSourceArgs](a.Registry, readSourceTool),
		tool.Register[tool.InspectVideoArgs](a.Registry, inspectVideoTool),
		tool.Register[tool.ComputeArgs](a.Registry, a.Compute),
		tool.Register[tool.QuoteArgs](a.Registry, quoteTool),
		tool.Register[tool.WeatherArgs](a.Registry, weatherTool),
		tool.Register[tool.MapRouteArgs](a.Registry, mapRouteTool),
		tool.Register[tool.TripArgs](a.Registry, tool.NewTripToolWithDeps(a.Store, a.Compute.Renderer(), mapRouteTool, holidayClient)),
		tool.Register[tool.ScheduleArgs](a.Registry, tool.NewScheduleTool(a.Sched, a.Store)),
		tool.Register[tool.SendStickerArgs](a.Registry, tool.NewSendStickerTool(a.Stickers, a.Store)),
		tool.Register[tool.InteractArgs](a.Registry, interactTool),
		tool.Register[tool.FlagArgs](a.Registry, tool.NewFlagTool(a.Store)),
	}
	if cfg.Gazette.IsEnabled() {
		regErrs = append(regErrs, tool.Register[tool.GazetteArgs](a.Registry, tool.NewGazetteTool(a.Gazette)))
	}
	if cfg.Steam.IsEnabled() {
		regErrs = append(regErrs, tool.Register[tool.SteamArgs](a.Registry, tool.NewSteamTool(a.Steam)))
	}
	deepSeekWeb := tool.NewDeepSeekWebClient(a.Hub, cfg.Tools.DeepSeekAPIKey, cfg.Tools.DeepSeekBaseURL)
	linkParser.SetWebFetch(func(ctx context.Context, rawURL string) (string, string, error) {
		if !deepSeekWeb.IsConfigured() {
			return "", "", parser.ErrBlockedBySite
		}
		return deepSeekWeb.FetchStructured(ctx, rawURL)
	})
	linkParser.SetAMapPOILookup(mapRouteTool.LookupPOIDetail)
	if cfg.Tools.HasDeepSeekTools() {
		regErrs = append(regErrs, tool.Register[tool.DeepSeekSearchArgs](a.Registry, tool.NewDeepSeekSearchTool(deepSeekWeb)))
	}
	if cfg.Tools.IsDeepSeekImageSearchEnabled() {
		regErrs = append(regErrs, tool.Register[tool.ImageSearchArgs](a.Registry, tool.NewImageSearchTool(deepSeekWeb, a.Store)))
	}
	var googleSearchTool *tool.GoogleSearchTool
	if a.Hub.HasGemini() || strings.TrimSpace(cfg.Tools.GoogleSearchModel) != "" {
		googleSearchTool = tool.NewGoogleSearchTool(a.Hub, cfg.Tools.GoogleSearchModel)
		regErrs = append(regErrs, tool.Register[tool.GoogleSearchArgs](a.Registry, googleSearchTool))
	}
	var imageGenTool *tool.ImageGenTool
	if a.Hub.HasImageGen() {
		imageGenTool = tool.NewImageGenTool(a.Hub, a.Store, cfg.Tools.ImageGenCooldownUserSec, cfg.Tools.ImageGenCooldownChanSec)
		regErrs = append(regErrs, tool.Register[tool.GenerateImageArgs](a.Registry, imageGenTool))
	}
	var deepResearchTool *tool.DeepResearchTool
	if cfg.Tools.IsDeepResearchEnabled() {
		deepResearchTool = tool.NewDeepResearchTool(a.Hub, a.Registry)
		deepResearchTool.UpdateModelRole(cfg.Tools.DeepResearchModel)
		regErrs = append(regErrs, tool.Register[tool.DeepResearchArgs](a.Registry, deepResearchTool))
	}
	if cfg.Travel.Enabled {
		regErrs = append(regErrs, tool.Register[tool.TravelArgs](a.Registry, tool.NewTravelTool(a.Travel)))
	}
	if cfg.Trading.Enabled {
		regErrs = append(regErrs, tool.Register[tool.PortfolioArgs](a.Registry, tool.NewPortfolioTool(a.Trading)))
	}
	if cfg.KB.Enabled && a.KB != nil {
		regErrs = append(regErrs, tool.Register[tool.KBSearchArgs](a.Registry, tool.NewKBSearchTool(a.KB, cfg.KB.MaxResults)))
	}
	if err := errors.Join(regErrs...); err != nil {
		return nil, err
	}

	// Connect MCP servers only for live runtime (serve), skipping network calls during offline CLI commands.
	a.MCP = tool.NewMCPBridge(a.Store, a.Logger)
	a.MCP.SetHub(a.Hub)
	if enableTransport && len(cfg.MCP.Servers) > 0 {
		mcpStart := time.Now()
		initCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		a.MCP.InitAndRegister(initCtx, cfg.MCP.Servers, a.Registry)
		cancel()
		a.Logger.Info("mcp tools initialized", "elapsed_ms", time.Since(mcpStart).Milliseconds())
	}
	readSourceTool.SetWebReaderFallback(func(ctx context.Context, rawURL string) (string, error) {
		var lastErr error
		if deepSeekWeb.IsConfigured() {
			if text, err := deepSeekWeb.Fetch(ctx, rawURL); err == nil && strings.TrimSpace(text) != "" {
				return text, nil
			} else if err != nil {
				lastErr = err
			}
		}
		if a.MCP.HasWebReader() {
			return a.MCP.InvokeWebReader(ctx, rawURL)
		}
		if lastErr != nil {
			return "", lastErr
		}
		return "", errors.New("no web reader fallback configured")
	})
	// Narrow built-in web_search to github/hf_mirror/arxiv when a primary general search tool is registered.
	if a.Registry.HasToolContaining("web_search_prime") || a.Registry.HasToolContaining("deepseek_search") {
		if err := tool.Register[tool.SpecializedWebSearchArgs](a.Registry, tool.NewSpecializedWebSearchTool(webSearchTool)); err != nil {
			return nil, err
		}
	}
	a.Registry.Freeze() // Freeze sorted OpenAI tool declarations for 100% KV Prefix Cache stability.

	a.Runner = agent.NewRunner(a.Hub, a.Store, a.Frames, a.Registry, a.Logger)
	if enableTransport {
		a.Runner.EnableAsyncTelemetry()
	}
	a.Rooms = room.NewManager(room.Dependencies{
		Config: a.Config, Store: a.Store, Policy: a.Policy, Hub: a.Hub, Frames: a.Frames,
		Runner: a.Runner, Memory: a.Memory, Stickers: a.Stickers, Travel: a.Travel, Trading: a.Trading,
		Registry: a.Registry, Parser: linkParser, Transport: a.Trans, Logger: a.Logger,
	})
	a.Sched.SetMemoryHooks(a.Memory, a.Policy)
	a.Travel.SetHooks(a.Rooms, a.Policy)
	a.Sched.SetTravelHooks(a.Travel)
	a.Trading.SetHooks(a.Rooms, a.Policy)
	a.Sched.SetTradingHooks(a.Trading)
	a.Gazette.SetHooks(a.Rooms, a.Policy)
	a.Sched.SetGazetteHooks(a.Gazette)
	a.Steam.SetHooks(a.Rooms, a.Policy)
	a.Sched.SetSteamHooks(a.Steam)
	a.Sched.SetSegmentHooks(a.Rooms)

	if cfg.Console.Enabled {
		if a.Console, err = console.NewServer(console.Dependencies{
			Listen: cfg.Console.Listen, Token: tok,
			TrustAuthHeader: cfg.Console.TrustAuthHeader,
			TrustRoleHeader: cfg.Console.TrustRoleHeader,
			TrustRoleValue:  cfg.Console.TrustRoleValue,
			TrustedProxies:  cfg.Console.TrustedProxies,
			Config:          a.Config, Store: a.Store,
			Hub: a.Hub, Rooms: a.Rooms, Memory: a.Memory, Registry: a.Registry, Stickers: a.Stickers,
			Travel: a.Travel, Trading: a.Trading, Billing: a.Billing, Logs: a.Logs,
		}); err != nil {
			return nil, err
		}
	}

	// Wire atomic config hot-reload callbacks across all subsystems.
	a.Config.OnReload(func(newCfg *config.Config) {
		if err := a.Policy.Update(newCfg.Policy); err != nil {
			a.Logger.Error("policy reload failed", "err", err)
			return
		}
		a.Hub.UpdateConfig(newCfg.Models)
		a.Frames.UpdateConfig(newCfg.Frame)
		a.Store.Blobs().UpdateLimits(newCfg.Frame.ImageMaxDim, newCfg.Frame.MaxImageMiB)
		a.Store.Blobs().SetAnimatedMaxFrames(newCfg.Frame.AnimatedMaxFrames)
		inspectVideoTool.UpdateConfig(newCfg.Frame.MaxInboundVideoMiB, newCfg.Frame.VideoNativeURL)
		a.Memory.SetIgnoredBots(newCfg.Policy.IgnoredBots)
		a.Memory.SetEpisodeCenterAlpha(newCfg.Frame.EpisodeCenterAlpha)
		a.Memory.SetLocation(newCfg.Location())
		recallTool.SetLocation(newCfg.Location())
		a.Stickers.UpdateConfig(newCfg.Sticker)
		a.Travel.UpdateConfig(newCfg.Travel, newCfg.Location(), newCfg.PersonaText, newCfg.Tools.ChartFontPath, newCfg.Tools.SSRFAllowHosts)
		a.Travel.SetSearchModel(newCfg.Tools.GoogleSearchModel)
		a.Travel.SetDisableLiveBuzz(!newCfg.Travel.IsLiveBuzzEnabled())
		a.Trading.UpdateConfig(newCfg.Trading, newCfg.Location(), newCfg.PersonaText, newCfg.Tools.ChartFontPath)
		a.Gazette.UpdateConfig(newCfg.Gazette, newCfg.Location(), newCfg.Tools.ChartFontPath, newCfg.Policy.IgnoredBots)
		a.Steam.UpdateConfig(newCfg.Steam, newCfg.Location(), newCfg.Tools.ChartFontPath)
		if a.KB != nil {
			a.KB.UpdatePath(newCfg.KB.Path)
		}
		if a.Billing != nil {
			a.Billing.UpdateConfig(newCfg.Billing, newCfg.Models, newCfg.Location())
		}
		a.Sched.SetMediaQuotas(newCfg.Frame.RoomMediaMiB, newCfg.Frame.TotalMediaMiB)
		a.Sched.SetFTSRetentionDays(newCfg.Frame.FTSRetentionDays)
		a.Sched.SetStickerPackDir(newCfg.Sticker.PackDir)
		a.Sched.UpdateConfig(newCfg.Location(), newCfg.Tools.MaxSchedulesPerChannel, newCfg.Tools.MinCronIntervalMinutes)
		a.Registry.UpdateDefaultTimeout(time.Duration(newCfg.Tools.DefaultTimeoutSec) * time.Second)
		a.Compute.UpdateConfig(newCfg.Tools.ChartFontPath, newCfg.Tools.StarlarkMaxSteps, newCfg.Tools.StarlarkTimeoutSec)
		a.Rooms.UpdateHTTPConfig(newCfg.Tools.SSRFAllowHosts, newCfg.Tools.OverseasProxyURL)
		linkParser.UpdateOptions(parser.OptionsFromConfig(newCfg, a.Logger))
		for _, u := range httpConfigUpdaters {
			u.UpdateHTTPConfig(newCfg.Tools.SSRFAllowHosts, newCfg.Tools.OverseasProxyURL)
		}
		weatherTool.SetAMapConfig(newCfg.Tools.AMapAPIKey, "")
		mapRouteTool.UpdateConfig(newCfg.Tools.SSRFAllowHosts, newCfg.Tools.OverseasProxyURL, newCfg.Tools.AMapAPIKey, newCfg.Tools.OSRMBaseURL)
		mapRouteTool.UpdateExtraConfig(newCfg.Tools.GooglePlacesAPIKey, newCfg.Tools.OverpassBaseURL)
		holidayClient.UpdateConfig(newCfg.Tools.SSRFAllowHosts, newCfg.Tools.OverseasProxyURL, newCfg.Tools.HolidaysBaseURL)
		deepSeekWeb.UpdateConfig(newCfg.Tools.DeepSeekAPIKey, newCfg.Tools.DeepSeekBaseURL)
		if googleSearchTool != nil {
			googleSearchTool.UpdateModel(newCfg.Tools.GoogleSearchModel)
		}
		if imageGenTool != nil {
			imageGenTool.UpdateCooldowns(newCfg.Tools.ImageGenCooldownUserSec, newCfg.Tools.ImageGenCooldownChanSec)
		}
		if deepResearchTool != nil {
			deepResearchTool.UpdateModelRole(newCfg.Tools.DeepResearchModel)
		}
		interactTool.UpdateAllowRelayChannels(newCfg.Tools.AllowRelayChannels)
		a.Logger.Info("configuration hot-reloaded")
	})

	ok = true
	return a, nil
}

// Serve runs transport, rooms, scheduler, config watcher, and console until SIGTERM/SIGINT,
// then drains in-flight work for up to 15s and executes WAL PASSIVE checkpoint.
func (a *App) Serve(ctx context.Context) error {
	ctx, stop := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	runCtx, runCancel := context.WithCancel(ctx)
	defer runCancel()

	bootStart := time.Now()
	// Warm float16 vector indexes asynchronously so /healthz and OneBot WS come online immediately
	// even on slow rotational storage; load smaller sticker vectors first to avoid cold-disk I/O thrashing
	// with the larger episodes table. Semantic search degrades cleanly to FTS5 until warmup finishes.
	indexDone := make(chan struct{})
	go func() {
		defer close(indexDone)
		t0 := time.Now()
		if n, err := a.Stickers.LoadIndex(runCtx); err == nil {
			a.Logger.Info("loaded sticker vectors", "count", n, "elapsed_ms", time.Since(t0).Milliseconds())
		} else if runCtx.Err() == nil {
			a.Logger.Warn("failed to load sticker vectors", "err", err)
		}
		if runCtx.Err() != nil {
			return
		}
		t1 := time.Now()
		if n, err := a.Memory.LoadIndex(runCtx); err == nil {
			a.Logger.Info("loaded episode vectors", "count", n, "elapsed_ms", time.Since(t1).Milliseconds())
		} else if runCtx.Err() == nil {
			a.Logger.Warn("failed to load episode vectors", "err", err)
		}
	}()
	if err := a.Config.Watch(runCtx, func(err error) { a.Logger.Warn("config hot-reload rejected", "err", err) }); err != nil {
		a.Logger.Warn("config fsnotify watch disabled", "err", err)
	}

	schedDone := make(chan struct{})
	go func() { defer close(schedDone); a.Sched.Start(runCtx) }()

	if a.Console != nil {
		go func() {
			a.Logger.Info("admin console listening", "addr", a.Config.Get().Console.Listen)
			if err := a.Console.Start(); err != nil {
				a.Logger.Error("console server error", "err", err)
			}
		}()
	}
	if a.Trans != nil {
		if err := a.Trans.Start(runCtx, a.Rooms.Dispatch); err != nil {
			runCancel()
			if a.Console != nil {
				sdCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				_ = a.Console.Shutdown(sdCtx)
				cancel()
			}
			select {
			case <-schedDone:
			case <-time.After(2 * time.Second):
				a.Logger.Warn("scheduler shutdown wait timed out after transport start failure")
			}
			select {
			case <-indexDone:
			case <-time.After(2 * time.Second):
				a.Logger.Warn("index warmup shutdown wait timed out after transport start failure")
			}
			if a.Rooms != nil {
				a.Rooms.Drain(2 * time.Second)
				a.Rooms.CancelStickers()
			}
			if cerr := a.closeErr(); cerr != nil {
				a.Logger.Warn("cleanup after transport start failure returned error", "err", cerr)
			}
			return err
		}
	}

	if a.Billing != nil {
		a.Billing.Start()
	}
	a.Logger.Info("fatfish started", "tools", len(a.Registry.Definitions()), "boot_ms", time.Since(bootStart).Milliseconds())
	<-ctx.Done()
	runCancel()
	a.Logger.Info("shutdown signal received, draining up to 15s...")

	// Graceful Shutdown (SPEC 11.3): fit all drain steps strictly inside the 15s budget,
	// leaving >=3s for Store.Close() WAL checkpoint under Docker --stop-timeout 20.
	if a.Trans != nil {
		_ = a.Trans.StopInbound()
	}
	drainDeadline := time.Now().Add(15 * time.Second)
	budget := func(capD time.Duration) time.Duration {
		rem := time.Until(drainDeadline)
		if rem <= 0 {
			return 250 * time.Millisecond
		}
		return min(rem, capD)
	}
	a.Rooms.Drain(budget(10 * time.Second))
	if a.Runner != nil {
		a.Runner.Drain(budget(2 * time.Second))
	}
	if a.Stickers != nil {
		a.Stickers.Drain(budget(2 * time.Second))
	}
	if a.Rooms != nil {
		a.Rooms.CancelStickers()
	}
	select {
	case <-schedDone:
	case <-time.After(budget(2 * time.Second)):
		a.Logger.Warn("scheduler shutdown wait timed out")
	}
	select {
	case <-indexDone:
	case <-time.After(budget(2 * time.Second)):
		a.Logger.Warn("index warmup shutdown wait timed out")
	}
	if a.Trans != nil {
		_ = a.Trans.Stop()
	}
	if a.Console != nil {
		sdCtx, cancel := context.WithTimeout(context.Background(), budget(2*time.Second))
		_ = a.Console.Shutdown(sdCtx)
		cancel()
	}
	if err := a.closeErr(); err != nil {
		return err
	}
	a.Logger.Info("fatfish shutdown complete")
	return nil
}

func reportCheck(label, okMsg string, err error) {
	if err != nil {
		fmt.Printf("[WARN] %s: %v\n", label, err)
		return
	}
	fmt.Printf("[OK] %s %s\n", label, okMsg)
}

// Check runs all pre-flight diagnostics for `fatfish check` (SPEC §11.1).
func (a *App) Check(ctx context.Context) error {
	cfg := a.Config.Get()
	fmt.Printf("[OK] YAML config parsed & %d policy expr rules compiled\n", 3+len(cfg.Policy.Overrides))
	if err := a.Compute.Renderer().VerifyFont(); err != nil {
		return fmt.Errorf("[FAIL] chart font (%s): %w", cfg.Tools.ChartFontPath, err)
	}
	fmt.Printf("[OK] TrueType CJK font loaded: %s\n", cfg.Tools.ChartFontPath)
	if p, err := exec.LookPath("pdftotext"); err != nil {
		fmt.Println("[WARN] pdftotext not found in PATH (PDF extraction disabled)")
	} else {
		fmt.Printf("[OK] pdftotext available: %s\n", p)
	}
	fmt.Printf("[OK] Frozen tool registry ready (%d tools, hash=%s)\n", len(a.Registry.Definitions()), a.Registry.Hash()[:12])

	if cfg.Transport.OneBot.WSListen != "" || cfg.Transport.OneBot.WSURL != "" {
		reportCheck("transport onebot", "ready", onebot.New(cfg.Transport.OneBot, a.Logger).Probe(ctx))
	}
	roles := []string{"primary", "fast", "distill", "embed", "rerank", "asr"}
	if cfg.Models.Translate.IsEnabled() {
		roles = append(roles, "translate")
	}
	if a.Hub.HasDecisionPrimary() {
		roles = append(roles, "decision")
	}
	if a.Hub.HasDecisionFallback() {
		roles = append(roles, "decision_fallback")
	}
	for _, role := range roles {
		reportCheck(fmt.Sprintf("inference endpoint %-9s", role), "reachable", a.Hub.ProbeEndpoint(ctx, role))
	}
	if len(cfg.MCP.Servers) > 0 && a.MCP != nil {
		for name, err := range a.MCP.Probe(ctx, cfg.MCP.Servers) {
			reportCheck(fmt.Sprintf("mcp server %-14s", name), "reachable", err)
		}
	}
	return nil
}

func (a *App) closeErr() error {
	if a.Rooms != nil {
		a.Rooms.CancelStickers()
	}
	if a.Travel != nil {
		a.Travel.Close()
	}
	if a.Trading != nil {
		a.Trading.Close()
	}
	if a.Gazette != nil {
		a.Gazette.Close()
	}
	if a.Steam != nil {
		a.Steam.Close()
	}
	if a.MCP != nil {
		a.MCP.Close()
	}
	if a.KB != nil {
		_ = a.KB.Close()
	}
	if a.Hub != nil {
		a.Hub.SetErrorSink(nil)
		a.Hub.SetUsageSink(nil)
	}
	if a.Billing != nil {
		a.Billing.Close()
	}
	a.inferErrOnce.Do(func() {
		if a.inferErrCh != nil {
			close(a.inferErrCh)
			select {
			case <-a.inferErrDone:
			case <-time.After(2 * time.Second):
			}
		}
	})
	if a.Store != nil {
		return a.Store.Close()
	}
	return nil
}

// Close releases Store, KB, and MCP resources for CLI subcommands.
func (a *App) Close() { _ = a.closeErr() }

type dispatcherFunc func(model.SystemTriggerEvent)

func (f dispatcherFunc) DispatchSystem(ev model.SystemTriggerEvent) { f(ev) }

type kbGuideAdapter struct{ svc *kb.Service }

func (k kbGuideAdapter) LookupCityGuides(ctx context.Context, city model.TravelCity) []string {
	if k.svc == nil || !k.svc.Enabled() {
		return nil
	}
	var out []string
	seen := make(map[string]bool, 6)
	addChunk := func(c kb.Chunk) {
		key := c.Breadcrumb + "|" + c.Content
		if !seen[key] && strings.TrimSpace(c.Content) != "" {
			seen[key] = true
			out = append(out, c.Breadcrumb+": "+c.Content)
		}
	}
	queries := [3][2]string{
		{"neighborhood", "住宿 片区 街区"},
		{"food", "美食 小吃 咖啡"},
		{"transport", "地铁 交通 步行"},
	}
	var catHits [3][]kb.Chunk
	util.RunParallel(
		func() {
			catHits[0], _ = k.svc.Search(ctx, kb.SearchOptions{Query: queries[0][1], Entity: city.NameZH, Category: queries[0][0], Limit: 1, SkipRerank: true})
		},
		func() {
			catHits[1], _ = k.svc.Search(ctx, kb.SearchOptions{Query: queries[1][1], Entity: city.NameZH, Category: queries[1][0], Limit: 1, SkipRerank: true})
		},
		func() {
			catHits[2], _ = k.svc.Search(ctx, kb.SearchOptions{Query: queries[2][1], Entity: city.NameZH, Category: queries[2][0], Limit: 1, SkipRerank: true})
		},
	)
	for _, chunks := range catHits {
		if len(chunks) > 0 {
			addChunk(chunks[0])
		}
	}
	// Many Lonely Planet books index entity at the country/list level while city details live in chunk body text
	// (e.g., Berlin/Paris/Lisbon/New York). Fall back to content-wide city search when entity hits are sparse.
	if len(out) < 2 {
		for _, q := range []string{
			city.NameZH + " 街区 美食 咖啡 交通",
			city.Name + " " + city.CountryZH,
		} {
			if chunks, err := k.svc.Search(ctx, kb.SearchOptions{Query: q, Limit: 2, SkipRerank: true}); err == nil {
				for _, c := range chunks {
					if strings.Contains(c.Content, city.NameZH) || strings.Contains(c.Breadcrumb, city.NameZH) ||
						(city.Name != "" && strings.Contains(strings.ToLower(c.Content), strings.ToLower(city.Name))) {
						addChunk(c)
					}
				}
			}
			if len(out) >= 3 {
				break
			}
		}
	}
	return out
}
