package room

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/infer"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/util"
)

type detectedFlag struct {
	category   string
	keyword    string
	checkAfter time.Time
	expires    time.Time
}

var (
	flagSleepRe = regexp.MustCompile(`(?i)(再熬夜.{0,6}(狗|猪|剁手|不是人|就死|自罚)|再不睡.{0,6}(狗|猪|不是人)|再也不熬夜|今晚(一定|必须|绝对|肯定|争取|准备)(早睡|不熬夜|早点睡)|今天(一定|必须|绝对)(早睡|不熬夜|早点睡)|(11|十一|12|十二|1|一|2|两)点前(一定|必须|绝对|肯定)?睡|明天(一定|必须|绝对)(早起|不赖床))`)
	flagSpendRe = regexp.MustCompile(`(?i)(再买.{0,8}(剁手|是狗|吃土|就死|我姓)|再氪(金)?.{0,6}(狗|剁手|吃土)|这(个)?月(绝不|不再|一定不|不准|坚决不)(买|消费|氪金|剁手)|再冲动消费|绝不再(买|剁手|氪金|乱花钱)|发誓不(再)?(买|氪)|再也不(买|氪金|剁手|点外卖|乱花钱)[^\n，。！!？?]{0,12})`)
	flagTradeRe = regexp.MustCompile(`(?i)(跌破.{0,12}(销户|退圈|割肉|不玩|清仓|止损)|涨到.{0,12}(就卖|清仓|止盈|退圈)|再(追高|满仓|梭哈|开合约|加仓|抄底|碰杠杆|做空|做多).{0,8}(是狗|剁手|销户|退圈|就死|吃土|我姓)|最后一次(加仓|抄底|梭哈|满仓|补仓|开合约)|再碰.{0,8}(A股|大A|合约|期货|币圈|期权|杠杆).{0,6}(狗|剁手|销户|退圈)|再也不(做多|做空|抄底|追高|满仓|梭哈|加仓|开合约|碰杠杆|乱卖|乱买|割肉|买期权|大仓位买)[^\n，。！!？?]{0,16}|誓死效忠[^\n，。！!？?]{1,10})`)
	flagQuitRe  = regexp.MustCompile(`(?i)(正式退游|卸载.{0,8}再也不|(彻底|正式|坚决|开始)戒(烟|酒|奶茶|咖啡|外卖|夜宵|熬夜|游戏|碳水|糖)|从(今天|明天|这周)起(不喝|不吃|戒)(烟|酒|奶茶|咖啡|外卖|夜宵|游戏|甜食|可乐)|再也不(喝|抽|吃|玩|打)(烟|酒|奶茶|咖啡|外卖|夜宵|游戏|甜食|可乐|酒糟)?[^\n，。！!？?]{0,8})`)
	flagGoalRe  = regexp.MustCompile(`(?i)((立个|立下|插个)\s*flag|这周(一定|必须|绝对)要?(写完|看完|背完|做完|健身|跑步|减肥|早睡|运动)|明天(一定|必须|绝对)要?[^\n，。！!？?]{2,12}|不.{1,10}(直播吃|直播倒立|女装|请全群|发红包))`)

	spendBustKWs = []string{"买了", "下单了", "刚入", "氪了", "剁手了", "冲了一单", "又买", "真香", "到货了", "付款了", "又剁"}
	tradeBustKWs = []string{"抄底", "加仓了", "梭哈", "满仓", "追高", "开了多", "开了空", "做多", "做空", "又买了", "刚买进", "补仓", "上车了", "加了一手", "进场了", "卖飞", "接飞刀"}
	quitBustKWs  = []string{"喝了", "点了", "买了", "抽了", "玩了", "吃了", "又", "真香", "真好", "刚点", "刚喝", "刚吃", "来一杯", "来一局", "下回来了", "没忍住"}
	quitObjectRe = regexp.MustCompile(`(?:戒|不喝|不吃|再也不(?:喝|抽|吃|玩|打))(烟|酒|奶茶|咖啡|外卖|夜宵|游戏|碳水|糖|甜食|可乐|酒糟)`)
)

func detectMemberFlag(txt string, now time.Time) (detectedFlag, bool) {
	t := strings.TrimSpace(txt)
	rlen := len([]rune(t))
	if rlen < 5 || rlen > 120 || strings.ContainsAny(t, "?？") {
		return detectedFlag{}, false
	}
	if util.ContainsAny(t, "如果我", "假如", "别人说", "他说", "她说", "有人说", "谁说", "笑死", "哈哈哈哈哈") {
		return detectedFlag{}, false
	}
	switch {
	case flagSleepRe.MatchString(t):
		return detectedFlag{category: "sleep", expires: now.Add(48 * time.Hour)}, true
	case flagTradeRe.MatchString(t):
		return detectedFlag{category: "trade", checkAfter: now.Add(4 * 24 * time.Hour), expires: now.Add(14 * 24 * time.Hour)}, true
	case flagSpendRe.MatchString(t):
		return detectedFlag{category: "spend", checkAfter: now.Add(5 * 24 * time.Hour), expires: now.Add(14 * 24 * time.Hour)}, true
	case flagQuitRe.MatchString(t):
		kw := ""
		if m := quitObjectRe.FindStringSubmatch(t); len(m) >= 2 {
			kw = m[1]
		} else if strings.Contains(t, "再也不喝") {
			kw = "喝"
		} else if strings.Contains(t, "再也不抽") {
			kw = "抽"
		}
		return detectedFlag{category: "quit", keyword: kw, checkAfter: now.Add(5 * 24 * time.Hour), expires: now.Add(14 * 24 * time.Hour)}, true
	case flagGoalRe.MatchString(t):
		return detectedFlag{category: "goal", checkAfter: now.Add(3 * 24 * time.Hour), expires: now.Add(10 * 24 * time.Hour)}, true
	default:
		return detectedFlag{}, false
	}
}

func isFlagBustedByMessage(f model.MemberFlag, txt string, now time.Time, loc *time.Location) bool {
	if f.Status != "active" || now.Sub(f.CreatedAt) < 90*time.Minute {
		return false
	}
	t := strings.TrimSpace(txt)
	if len([]rune(t)) < 2 {
		return false
	}
	switch f.Category {
	case "sleep":
		h := now.In(loc).Hour()
		return h >= 1 && h <= 5
	case "spend":
		return now.Sub(f.CreatedAt) >= 2*time.Hour && util.ContainsAny(t, spendBustKWs...)
	case "trade":
		return now.Sub(f.CreatedAt) >= 2*time.Hour && util.ContainsAny(t, tradeBustKWs...)
	case "quit":
		if now.Sub(f.CreatedAt) < 3*time.Hour || f.Keyword == "" {
			return false
		}
		if !strings.Contains(t, f.Keyword) {
			return false
		}
		return util.ContainsAny(t, quitBustKWs...)
	default:
		return false
	}
}

// maybeCaptureMemberFlagAsync silently inspects a message for self-imposed vows/flags
// and stores verified ones in SQLite without blocking incoming chat processing.
func (r *Room) maybeCaptureMemberFlagAsync(msg *model.Message, cfg *config.Config, now time.Time) {
	if !r.ch.IsGroup() || msg == nil || msg.FromBot || !isHumanID(msg.SenderID) || !cfg.FlagCatcher.IsEnabled() || r.mgr.Store == nil {
		return
	}
	txt := strings.TrimSpace(msg.TextOnly())
	det, ok := detectMemberFlag(txt, now)
	if !ok {
		return
	}
	useDec := r.decisionEnabled(cfg)
	ch, senderID, senderName := r.ch, msg.SenderID, msg.SenderName
	quote := util.ClipRunes(txt, 80)
	maxPerChan := cfg.FlagCatcher.MaxPerChannel
	r.mgr.wg.Go(func() {
		ctx, cancel := context.WithTimeout(r.mgr.shutdownCtx, 6*time.Second)
		defer cancel()
		if useDec {
			resp, err := r.mgr.Hub.Decide(ctx, infer.DecisionRequest{
				InputText: fmt.Sprintf("%s: %s", senderName, quote),
				Questions: map[string]infer.DecisionQuestion{
					"is_real_flag": infer.NoulQ("这条群聊消息是否是发言人本人认真或半开玩笑给自己立的 Flag/发誓/毒奶/承诺（而不是转述别人、开玩笑调侃第三方、纯引用或提问）？"),
				},
				Timeout:         3 * time.Second,
				FallbackTimeout: 5 * time.Second,
				PreferLocal:     true,
				Background:      true,
			})
			if err == nil {
				if p, _, ok := resp.Noul("is_real_flag"); ok && p < 0.55 {
					return
				}
			}
		}
		flagRec := &model.MemberFlag{
			ChannelID:    ch,
			MemberID:     senderID,
			MemberName:   senderName,
			Quote:        quote,
			Category:     det.category,
			Keyword:      det.keyword,
			Status:       "active",
			CheckAfterAt: det.checkAfter,
			ExpiresAt:    det.expires,
			CreatedAt:    now,
		}
		if added, err := r.mgr.Store.AddMemberFlag(ctx, flagRec, maxPerChan); err == nil && added {
			r.mgr.Logger.Info("captured member flag", "channel", ch, "category", det.category, "flag_id", flagRec.ID)
		}
	})
}

// tryBustMemberFlag checks whether an incoming human message catches an active flag red-handed.
func (r *Room) tryBustMemberFlag(ctx context.Context, msg *model.Message, cfg *config.Config, now time.Time) (*model.MemberFlag, bool) {
	if !r.ch.IsGroup() || msg == nil || msg.FromBot || !isHumanID(msg.SenderID) || !cfg.FlagCatcher.IsEnabled() || r.mgr.Store == nil {
		return nil, false
	}
	cd := intSec(cfg.FlagCatcher.BustCooldownSec)
	if cd <= 0 {
		cd = 5 * time.Minute
	}
	if sinceRecent(r.lastFlagBust, now, cd) {
		return nil, false
	}
	txt := strings.TrimSpace(msg.TextOnly())
	if len([]rune(txt)) < 2 {
		return nil, false
	}
	loc := cfg.Location()
	// Fast in-memory pre-filter avoids a synchronous SQLite query inside the Room Actor on ~99% of messages.
	h := now.In(loc).Hour()
	if !(h >= 1 && h <= 5) && !util.ContainsAny(txt, spendBustKWs...) && !util.ContainsAny(txt, tradeBustKWs...) && !util.ContainsAny(txt, quitBustKWs...) {
		return nil, false
	}
	flags, err := r.mgr.Store.ListActiveMemberFlags(ctx, r.ch, msg.SenderID, now, 6)
	if err != nil || len(flags) == 0 {
		return nil, false
	}
	for i := range flags {
		if isFlagBustedByMessage(flags[i], txt, now, loc) {
			f := flags[i]
			_ = r.mgr.Store.MarkFlagStatus(ctx, f.ID, "busted", now)
			r.lastFlagBust = now
			return &f, true
		}
	}
	return nil, false
}
