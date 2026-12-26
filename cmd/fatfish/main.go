package main

import (
	"cmp"
	"context"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"runtime/debug"
	"time"

	"go.yaml.in/yaml/v4"

	"github.com/iMMIQ/fatfish/internal/app"
	"github.com/iMMIQ/fatfish/internal/eval"
	"github.com/iMMIQ/fatfish/internal/ingest"
	"github.com/iMMIQ/fatfish/internal/memory"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/sticker"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	sub, args := os.Args[1], os.Args[2:]
	var err error
	switch sub {
	case "serve":
		err = withApp("serve", args, true, nil, (*app.App).Serve)
	case "check":
		err = withApp("check", args, false, nil, (*app.App).Check)
	case "ingest":
		err = cmdIngest(args)
	case "distill":
		err = cmdDistill(args)
	case "memory":
		err = cmdMemory(args)
	case "profiles":
		err = cmdProfiles(args)
	case "reindex":
		err = cmdReindex(args)
	case "eval":
		err = cmdEval(args)
	case "comedy-report":
		err = cmdComedyReport(args)
	case "healthcheck":
		err = cmdHealthcheck(args)
	case "-h", "--help", "help":
		usage()
		return
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n", sub)
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Println(`fatfish — Pure-Go Multimodal Group & Personal AI Assistant Runtime

Usage:
  fatfish serve   -c fatfish.yaml
  fatfish check   -c fatfish.yaml
  fatfish ingest  -c fatfish.yaml [--messages history.jsonl] [--stickers ./dir --pack default]
  fatfish distill     -c fatfish.yaml [--channel <id>] [--limit 20] [--concurrency 2]
  fatfish memory      -c fatfish.yaml [--channel <id>] [--audit] [--repair-gaps] [--consolidate-lore] [--bench-centering] [--since-days 14]
  fatfish profiles    -c fatfish.yaml [--channel <id>] [--audit] [--prune] [--consolidate] [--force] [--dry-run] [--limit 20]
  fatfish reindex     -c fatfish.yaml [--eval queries.yaml] [--enrich] [--tag]
  fatfish eval        -c fatfish.yaml --suite configs/eval.example.yaml [--live] [--judge]
  fatfish comedy-report -c fatfish.yaml [--days 7] [--channel <id>] [--limit 10]
  fatfish healthcheck [-url http://127.0.0.1:6185/healthz] [-timeout 3s]`)
}

func withApp(name string, args []string, live bool, bindFlags func(*flag.FlagSet), fn func(*app.App, context.Context) error) error {
	fs := flag.NewFlagSet(name, flag.ExitOnError)
	cfgPath := fs.String("c", "configs/fatfish.example.yaml", "path to YAML config")
	if bindFlags != nil {
		bindFlags(fs)
	}
	_ = fs.Parse(args)
	if live && os.Getenv("GOMEMLIMIT") == "" {
		// Default soft memory limit for 512 MiB container deployments unless overridden via GOMEMLIMIT.
		debug.SetMemoryLimit(360 << 20)
	}
	a, err := app.New(*cfgPath, live)
	if err != nil {
		return err
	}
	if !live {
		defer a.Close()
	}
	return fn(a, context.Background())
}

func cmdIngest(args []string) error {
	var msgFile, stkDir, packID string
	return withApp("ingest", args, false, func(fs *flag.FlagSet) {
		fs.StringVar(&msgFile, "messages", "", "path to generic messages .jsonl")
		fs.StringVar(&stkDir, "stickers", "", "path to generic sticker pack directory")
		fs.StringVar(&packID, "pack", "default", "sticker pack ID")
	}, func(a *app.App, ctx context.Context) error {
		if msgFile == "" && stkDir == "" {
			return fmt.Errorf("specify --messages and/or --stickers")
		}
		if msgFile != "" {
			rep, err := ingest.MessagesJSONL(ctx, a.Store, msgFile)
			if err != nil {
				return err
			}
			fmt.Printf("Messages ingested: total=%d inserted=%d skipped=%d\n", rep.Total, rep.Inserted, rep.Skipped)
		}
		if stkDir != "" {
			rep, err := ingest.StickerDir(ctx, a.Store, stkDir, a.Config.Get().Sticker.PackDir, packID)
			if err != nil {
				return err
			}
			fmt.Printf("Stickers ingested: total=%d inserted=%d skipped=%d\n", rep.Total, rep.Inserted, rep.Skipped)
		}
		return nil
	})
}

func cmdDistill(args []string) error {
	var channel string
	var opts memory.DistillOptions
	return withApp("distill", args, false, func(fs *flag.FlagSet) {
		fs.StringVar(&channel, "channel", "", "optional canonical channel_id (defaults to all allowed channels)")
		fs.IntVar(&opts.MaxEpisodes, "limit", 0, "max episodes per channel (0 = unlimited)")
		fs.IntVar(&opts.Concurrency, "concurrency", 2, "worker concurrency")
		fs.IntVar(&opts.SinceDays, "since-days", 0, "only distill messages from the last N days (0 = all)")
		fs.StringVar(&opts.Role, "role", "distill", "model role (distill|fast|primary)")
	}, func(a *app.App, ctx context.Context) error {
		var targets []model.ChannelID
		if channel != "" {
			targets = []model.ChannelID{model.ChannelID(channel)}
		} else {
			chs, err := a.Store.ListChannels(ctx)
			if err != nil {
				return err
			}
			for _, c := range chs {
				if a.Policy.ChannelAllowed(c.ChannelID) {
					targets = append(targets, c.ChannelID)
				}
			}
		}
		total := 0
		for _, ch := range targets {
			opts.ChannelID = ch
			n, err := a.Memory.DistillChannel(ctx, opts)
			if err != nil {
				fmt.Fprintf(os.Stderr, "channel %s distill error: %v\n", ch, err)
				continue
			}
			if n > 0 {
				fmt.Printf("Distilled channel %s: +%d episode(s)\n", ch, n)
			}
			total += n
		}
		fmt.Printf("Total distilled episodes: %d\n", total)
		return nil
	})
}

func cmdMemory(args []string) error {
	var channel, role string
	var audit, repairGaps, pruneLore, consolidateLore, benchCentering, force bool
	var sinceDays, limit int
	return withApp("memory", args, false, func(fs *flag.FlagSet) {
		fs.StringVar(&channel, "channel", "", "optional canonical channel_id (defaults to all allowed channels)")
		fs.BoolVar(&audit, "audit", false, "print end-to-end L0/L1/L2 memory health metrics")
		fs.BoolVar(&repairGaps, "repair-gaps", false, "backfill uncovered >=8-message seq gaps behind distill checkpoint")
		fs.BoolVar(&pruneLore, "prune-lore", false, "run zero-LLM deterministic lore hygiene & deduplication")
		fs.BoolVar(&consolidateLore, "consolidate-lore", false, "run local-LLM Sleep Consolidation on channel lore")
		fs.BoolVar(&benchCentering, "bench-centering", false, "benchmark intra-channel episode cosine percentiles across centering alphas")
		fs.BoolVar(&force, "force", false, "force lore consolidation regardless of 7d cooldown or size threshold")
		fs.IntVar(&sinceDays, "since-days", 7, "lookback days for coverage audit / gap repair")
		fs.IntVar(&limit, "limit", 0, "optional max gap windows per channel when --repair-gaps is set (0 = unlimited)")
		fs.StringVar(&role, "role", "distill", "model role for gap repair / lore consolidation (distill|fast|primary)")
	}, func(a *app.App, ctx context.Context) error {
		if !audit && !repairGaps && !pruneLore && !consolidateLore && !benchCentering {
			audit = true
		}
		var targets []model.ChannelID
		if channel != "" {
			targets = []model.ChannelID{model.ChannelID(channel)}
		} else {
			chs, err := a.Store.ListChannels(ctx)
			if err != nil {
				return err
			}
			for _, c := range chs {
				if a.Policy.ChannelAllowed(c.ChannelID) {
					targets = append(targets, c.ChannelID)
				}
			}
		}
		if repairGaps {
			totalRepaired := 0
			for _, ch := range targets {
				n, err := a.Memory.RepairChannelGaps(ctx, ch, sinceDays, limit, role)
				if err != nil {
					fmt.Fprintf(os.Stderr, "channel %s repair-gaps error: %v\n", ch, err)
					continue
				}
				if n > 0 {
					fmt.Printf("[OK] Repaired gaps on %s: +%d episode(s)\n", ch, n)
				}
				totalRepaired += n
			}
			fmt.Printf("[OK] Total gap-repaired episodes: %d\n", totalRepaired)
		}
		if pruneLore && !consolidateLore {
			pruned, merged := 0, 0
			for _, ch := range targets {
				rep, err := a.Memory.PruneDirtyLore(ctx, ch)
				if err != nil {
					fmt.Fprintf(os.Stderr, "channel %s prune-lore error: %v\n", ch, err)
					continue
				}
				pruned += rep.PrunedInvalid
				merged += rep.MergedDups
			}
			fmt.Printf("[OK] Pruned lore across %d channel(s): invalid=%d merged_dups=%d\n", len(targets), pruned, merged)
		}
		if consolidateLore {
			pruned, merged, consChs := 0, 0, 0
			for _, ch := range targets {
				rep, err := a.Memory.ConsolidateChannelLore(ctx, ch, role, force)
				if err != nil {
					fmt.Fprintf(os.Stderr, "channel %s consolidate-lore error: %v\n", ch, err)
					continue
				}
				pruned += rep.PrunedInvalid
				merged += rep.MergedDups
				if rep.ConsolidatedTo > 0 {
					consChs++
					fmt.Printf("[OK] Consolidated lore on %s: %d -> %d entries\n", ch, rep.TotalBefore, rep.ConsolidatedTo)
				}
			}
			fmt.Printf("[OK] Lore consolidation complete: channels=%d invalid=%d merged_dups=%d\n", consChs, pruned, merged)
		}
		if benchCentering {
			bestCh := model.ChannelID("")
			bestCnt := 0
			for _, ch := range targets {
				eps, _, _ := a.Store.ListEpisodes(ctx, ch, 1000)
				if len(eps) > bestCnt {
					bestCnt, bestCh = len(eps), ch
				}
			}
			if bestCh != "" {
				rows, err := a.Memory.BenchmarkChannelCentering(ctx, bestCh, []float32{0.0, 0.4, 0.5, 0.6, 0.7})
				if err != nil {
					return err
				}
				fmt.Printf("[BENCH] Episode centering anisotropy on top channel (%d eps sampled):\n", bestCnt)
				for _, r := range rows {
					fmt.Printf("  alpha=%.2f  p50=%+.3f  p75=%+.3f  p90=%+.3f  (pairs=%d)\n", r.Alpha, r.P50, r.P75, r.P90, r.Pairs)
				}
			}
		}
		if audit {
			_, _ = a.Memory.LoadIndex(ctx)
			var totMsgs, totGaps, totLost, totEps, totMissEmb, totDg, totNotes, totLore, totLoreConf, totLoreVague, totLoreFresh int
			var covSum float64
			covChs := 0
			var topVecP50, topVecP75, topVecP90 float32
			topVecEps := 0
			topCentered := false
			for _, ch := range targets {
				rep, err := a.Memory.AuditChannelMemory(ctx, ch, sinceDays)
				if err != nil {
					continue
				}
				totMsgs += rep.MsgsRecent
				totGaps += rep.GapCount
				totLost += rep.GapLostMsgs
				totEps += rep.EpisodesTotal
				totMissEmb += rep.EpisodesMissingEmb
				totDg += rep.DigestsTotal
				totNotes += rep.NotesTotal
				totLore += rep.LoreTotal
				totLoreConf += rep.LoreConfirmed
				totLoreVague += rep.LoreVague
				totLoreFresh += rep.LoreFreshCandidates
				if rep.MsgsRecent >= 50 {
					covSum += rep.SeqCoveragePct
					covChs++
				}
				if rep.EpisodesTotal > topVecEps && rep.VecP50 != 0 {
					topVecEps = rep.EpisodesTotal
					topVecP50, topVecP75, topVecP90, topCentered = rep.VecP50, rep.VecP75, rep.VecP90, rep.VecCentered
				}
			}
			avgCov := 0.0
			if covChs > 0 {
				avgCov = covSum / float64(covChs)
			}
			fmt.Printf("[MEMORY AUDIT] channels=%d window=%dd msgs=%d avg_seq_cov=%.1f%% gaps(>=8)=%d lost_msgs=%d\n",
				len(targets), sinceDays, totMsgs, avgCov, totGaps, totLost)
			fmt.Printf("               episodes=%d missing_embed=%d digests=%d notes=%d vec(centered=%v p50=%.3f p75=%.3f p90=%.3f)\n",
				totEps, totMissEmb, totDg, totNotes, topCentered, topVecP50, topVecP75, topVecP90)
			fmt.Printf("               lore=%d confirmed(>=0.6)=%d fresh_cand(<14d)=%d vague=%d\n",
				totLore, totLoreConf, totLoreFresh, totLoreVague)
		}
		return nil
	})
}

func cmdProfiles(args []string) error {
	var channel, role string
	var audit, prune, consolidate, force, dryRun bool
	var limit, concurrency, minPending int
	return withApp("profiles", args, false, func(fs *flag.FlagSet) {
		fs.StringVar(&channel, "channel", "", "optional canonical channel_id (defaults to all allowed channels)")
		fs.BoolVar(&audit, "audit", false, "print quantitative profile health metrics")
		fs.BoolVar(&prune, "prune", false, "prune orphan/bot profiles, dirty/stale facts & jokes, and refresh behavioral tags")
		fs.BoolVar(&consolidate, "consolidate", false, "run LLM Sleep Consolidation on member profiles")
		fs.BoolVar(&force, "force", false, "consolidate all rich profiles regardless of pending_obs threshold")
		fs.BoolVar(&dryRun, "dry-run", false, "preview consolidation before/after without writing to DB")
		fs.IntVar(&limit, "limit", 0, "max profiles to consolidate per channel (0 = unlimited when --force, else 10)")
		fs.IntVar(&minPending, "min-pending", 4, "minimum pending_obs for incremental consolidation")
		fs.IntVar(&concurrency, "concurrency", 1, "LLM consolidation worker concurrency")
		fs.StringVar(&role, "role", "distill", "model role (distill|fast|primary)")
	}, func(a *app.App, ctx context.Context) error {
		if !audit && !prune && !consolidate {
			audit = true
		}
		var targets []model.ChannelID
		if channel != "" {
			targets = []model.ChannelID{model.ChannelID(channel)}
		} else {
			chs, err := a.Store.ListChannels(ctx)
			if err != nil {
				return err
			}
			for _, c := range chs {
				if a.Policy.ChannelAllowed(c.ChannelID) {
					targets = append(targets, c.ChannelID)
				}
			}
		}
		loc := a.Config.Get().Location()
		now := time.Now()
		if prune {
			var delRows int64
			var prFacts, prJokes, prEvs, merged, behs int
			for _, ch := range targets {
				rep, err := a.Memory.PruneDirtyProfiles(ctx, ch)
				if err != nil {
					fmt.Fprintf(os.Stderr, "channel %s prune error: %v\n", ch, err)
					continue
				}
				b, _ := a.Memory.RefreshChannelBehaviorTags(ctx, ch, now, loc)
				delRows += rep.DeletedProfiles
				prFacts += rep.PrunedFacts
				prJokes += rep.PrunedJokes
				prEvs += rep.PrunedEvents
				merged += rep.MergedDuplicates
				behs += b
			}
			fmt.Printf("[OK] Pruned profiles across %d channel(s): deleted_rows=%d pruned_facts=%d merged_dups=%d pruned_jokes=%d pruned_events=%d refreshed_behavior_tags=%d\n",
				len(targets), delRows, prFacts, merged, prJokes, prEvs, behs)
		}
		if consolidate {
			totalDone := 0
			for _, ch := range targets {
				if dryRun {
					profs, err := a.Store.ListAllProfiles(ctx, ch)
					if err != nil {
						continue
					}
					names, _ := a.Store.GetMemberNames(ctx, ch)
					shown := 0
					capN := limit
					if capN <= 0 {
						capN = 5
					}
					for _, p := range profs {
						if shown >= capN {
							break
						}
						if len(p.Facts) < 3 {
							continue
						}
						after, err := a.Memory.ConsolidateProfile(ctx, ch, p.MemberID, role, true)
						if err != nil || after == nil {
							fmt.Fprintf(os.Stderr, "dry-run %s/%s err=%v\n", ch, p.MemberID, err)
							continue
						}
						fmt.Printf("\n=== DRY-RUN %s (%s) ===\nBEFORE: %s\nAFTER : %s\n",
							names[p.MemberID], p.MemberID, memory.FormatMemberCard(p, names[p.MemberID]), memory.FormatMemberCard(*after, names[p.MemberID]))
						shown++
						totalDone++
					}
					continue
				}
				n, err := a.Memory.ConsolidateChannelProfiles(ctx, memory.ConsolidateOptions{
					ChannelID:     ch,
					MinPendingObs: minPending,
					MaxProfiles:   limit,
					Concurrency:   concurrency,
					Role:          role,
					ForceAll:      force,
				})
				if err != nil {
					fmt.Fprintf(os.Stderr, "channel %s consolidate error: %v\n", ch, err)
					continue
				}
				if n > 0 {
					fmt.Printf("Consolidated channel %s: %d profile(s)\n", ch, n)
				}
				totalDone += n
			}
			fmt.Printf("[OK] Total consolidated profiles: %d (dry_run=%v)\n", totalDone, dryRun)
		}
		if audit {
			var tot memory.ProfileAuditReport
			for _, ch := range targets {
				rep, err := a.Memory.AuditChannelProfiles(ctx, ch)
				if err != nil {
					continue
				}
				tot.TotalProfiles += rep.TotalProfiles
				tot.OrphanProfiles += rep.OrphanProfiles
				tot.BotProfiles += rep.BotProfiles
				tot.WithConfirmed += rep.WithConfirmed
				tot.WithSummary += rep.WithSummary
				tot.WithBoundary += rep.WithBoundary
				tot.WithBehaviorTag += rep.WithBehaviorTag
				tot.ConfirmedFacts += rep.ConfirmedFacts
				tot.TentativeFacts += rep.TentativeFacts
				tot.StaleOrDirtyFacts += rep.StaleOrDirtyFacts
				tot.DirtyJokes += rep.DirtyJokes
				tot.ExpiredEvents += rep.ExpiredEvents
			}
			confCov := 0.0
			if tot.TotalProfiles > 0 {
				confCov = float64(tot.WithConfirmed) * 100 / float64(tot.TotalProfiles)
			}
			convRate := 0.0
			if tot.ConfirmedFacts+tot.TentativeFacts > 0 {
				convRate = float64(tot.ConfirmedFacts) * 100 / float64(tot.ConfirmedFacts+tot.TentativeFacts)
			}
			fmt.Printf("[AUDIT] channels=%d profiles=%d orphan=%d bot=%d with_confirmed=%d (%.1f%%) with_summary=%d with_boundary=%d with_behavior=%d\n",
				len(targets), tot.TotalProfiles, tot.OrphanProfiles, tot.BotProfiles, tot.WithConfirmed, confCov, tot.WithSummary, tot.WithBoundary, tot.WithBehaviorTag)
			fmt.Printf("        confirmed_facts=%d tentative_facts=%d conv_ratio=%.1f%% stale_or_dirty_facts=%d dirty_jokes=%d expired_events=%d\n",
				tot.ConfirmedFacts, tot.TentativeFacts, convRate, tot.StaleOrDirtyFacts, tot.DirtyJokes, tot.ExpiredEvents)
		}
		return nil
	})
}

func cmdReindex(args []string) error {
	var evalFile string
	var enrich, tag, ftsOnly, force bool
	return withApp("reindex", args, false, func(fs *flag.FlagSet) {
		fs.StringVar(&evalFile, "eval", "", "optional YAML file of sticker eval queries to tune alpha")
		fs.BoolVar(&enrich, "enrich", false, "enrich missing sticker intent_text via LLM")
		fs.BoolVar(&tag, "tag", false, "vision-tag untagged needs_review stickers via primary multimodal model")
		fs.BoolVar(&ftsOnly, "fts-only", false, "rebuild all SQLite FTS5 tables only (skip sticker/episode re-embedding)")
		fs.BoolVar(&force, "force", false, "force re-embedding all existing episodes and daily digests even if vector dimension matches")
	}, func(a *app.App, ctx context.Context) error {
		logStep := func(warn, okFmt string, err error, args ...any) {
			if err != nil {
				fmt.Printf("[WARN] %s skipped: %v\n", warn, err)
				return
			}
			fmt.Printf("[OK] "+okFmt+"\n", args...)
		}
		if enrich || tag {
			enr, tgd, err := a.Stickers.EnrichAndTag(ctx, tag)
			logStep("sticker enrich/tag", "Sticker enrichment complete (enriched=%d, vision_tagged=%d)", err, enr, tgd)
		}
		if err := a.Store.RebuildFTS(ctx); err != nil {
			return fmt.Errorf("rebuild FTS5: %w", err)
		}
		fmt.Println("[OK] Rebuilt SQLite FTS5 tables")
		if ftsOnly {
			return nil
		}
		n, err := a.Memory.ReindexEmbeddingsWithForce(ctx, force)
		logStep("episode embedding reindex", "Episode vector index rebuilt (%d vectors)", err, n)
		if evalFile != "" {
			raw, err := os.ReadFile(evalFile)
			if err != nil {
				return err
			}
			var queries []sticker.EvalQuery
			if err := yaml.Unmarshal(raw, &queries); err != nil {
				return err
			}
			for _, alpha := range []float64{0.0, 0.5, 0.7, 1.0} {
				if _, err := a.Stickers.Reindex(ctx, alpha); err != nil {
					return err
				}
				rep := a.Stickers.EvaluateBenchmark(ctx, alpha, queries)
				fmt.Printf("alpha=%.1f  Recall@5=%.3f  UniqueTop1=%d/%d\n", rep.Alpha, rep.RecallAt5, rep.UniqueTop1, rep.Total)
			}
		}
		alpha := a.Config.Get().Sticker.DocCenteringAlpha
		sn, serr := a.Stickers.Reindex(ctx, alpha)
		logStep("sticker vector reindex", "Sticker dual-vector index rebuilt (%d stickers, alpha=%.2f)", serr, sn, alpha)
		return nil
	})
}

func cmdHealthcheck(args []string) error {
	fs := flag.NewFlagSet("healthcheck", flag.ContinueOnError)
	targetURL := fs.String("url", cmp.Or(os.Getenv("FATFISH_HEALTHCHECK_URL"), "http://127.0.0.1:6185/healthz"), "healthz endpoint URL")
	timeout := fs.Duration("timeout", 3*time.Second, "HTTP request timeout")
	if err := fs.Parse(args); err != nil {
		return err
	}
	cli := &http.Client{
		Timeout:   max(*timeout, 100*time.Millisecond),
		Transport: &http.Transport{Proxy: nil},
	}
	resp, err := cli.Get(*targetURL)
	if err != nil {
		return fmt.Errorf("healthcheck %s: %w", *targetURL, err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1024))
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("healthcheck %s: status %d", *targetURL, resp.StatusCode)
	}
	return nil
}

func cmdEval(args []string) error {
	var suitePath, judgeRole string
	var live, judge, verbose bool
	return withApp("eval", args, false, func(fs *flag.FlagSet) {
		fs.StringVar(&suitePath, "suite", "configs/eval.example.yaml", "path to YAML evaluation suite")
		fs.BoolVar(&live, "live", false, "execute live LLM turns against configured primary endpoint")
		fs.BoolVar(&judge, "judge", false, "score live replies using LLM-as-a-Judge rubric")
		fs.StringVar(&judgeRole, "judge-role", "auto", "model role for LLM-as-a-Judge (auto|decision|fast|primary)")
		fs.BoolVar(&verbose, "v", false, "print generated replies and judge details")
	}, func(a *app.App, ctx context.Context) error {
		suite, err := eval.LoadSuite(suitePath)
		if err != nil {
			return err
		}
		rep, err := eval.Run(ctx, suite, eval.Options{
			RunLive:   live,
			RunJudge:  judge,
			JudgeRole: judgeRole,
			Runner:    a.Runner,
			Hub:       a.Hub,
			Config:    a.Config.Get(),
			ToolsHash: a.Registry.Hash(),
		})
		if err != nil {
			return err
		}
		fmt.Printf("Eval Suite: %s (%d/%d passed, avg_latency=%dms", rep.SuiteName, rep.Passed, rep.Total, rep.AvgLatencyMs)
		if rep.AvgJudge > 0 {
			fmt.Printf(", avg_judge=%.2f/5", rep.AvgJudge)
		}
		fmt.Println(")")
		for _, r := range rep.Results {
			status := "PASS"
			if !r.Passed {
				status = "FAIL"
			}
			fmt.Printf("  [%s] %-26s domain=%-8s lat=%dms", status, r.Name, cmp.Or(r.DetectedDomain, "-"), r.LatencyMs)
			if r.JudgeScoreFloat > 0 {
				fmt.Printf(" judge=%.2f/5", r.JudgeScoreFloat)
			} else if r.JudgeScore > 0 {
				fmt.Printf(" judge=%d/5", r.JudgeScore)
			}
			fmt.Println()
			if verbose && r.JudgeReason != "" {
				fmt.Printf("         judge: %s\n", r.JudgeReason)
			}
			if verbose && r.ReplyText != "" {
				fmt.Printf("         reply: %s\n", r.ReplyText)
			}
			for _, f := range r.Failures {
				fmt.Printf("         -> %s\n", f)
			}
		}
		if rep.Failed > 0 {
			return fmt.Errorf("eval: %d/%d case(s) failed", rep.Failed, rep.Total)
		}
		return nil
	})
}

func cmdComedyReport(args []string) error {
	var chRaw string
	var days, limit int
	return withApp("comedy-report", args, false, func(fs *flag.FlagSet) {
		fs.StringVar(&chRaw, "channel", "", "optional channel ID filter")
		fs.IntVar(&days, "days", 7, "lookback days (default 7)")
		fs.IntVar(&limit, "limit", 10, "max top hits / flops to display")
	}, func(a *app.App, ctx context.Context) error {
		rep, err := eval.BuildComedyReport(ctx, a.Store, model.ChannelID(chRaw), days, limit)
		if err != nil {
			return err
		}
		fmt.Print(rep.Format())
		return nil
	})
}
