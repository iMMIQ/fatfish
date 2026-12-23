package room

import (
	"context"
	"math/rand"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/transport"
	"github.com/iMMIQ/fatfish/internal/util"
)

func (r *Room) handlePokePolicy(msg *model.Message, cfg *config.Config, isPokeOnly, mentionOnly bool, now time.Time) (pokedForPolicy, pokeBystander bool) {
	pokedForPolicy = msg.PokedBot && !mentionOnly
	if !isPokeOnly || mentionOnly {
		return pokedForPolicy, false
	}
	switch strings.ToLower(strings.TrimSpace(cfg.Policy.Poke.Mode)) {
	case "ignore":
		pokedForPolicy = false
	case "all":
		if !msg.PokedBot {
			pokedForPolicy, pokeBystander = false, true
		}
	}
	if pokedForPolicy && r.ch.IsGroup() {
		if cfg.Policy.Poke.CooldownSec > 0 && sinceRecent(r.lastPokeReply, now, intSec(cfg.Policy.Poke.CooldownSec)) {
			pokedForPolicy = false
		} else {
			if !sinceRecent(r.pokeWindowAt, now, 10*time.Minute) {
				r.pokeStreak = 0
			}
			r.pokeStreak++
			r.pokeWindowAt = now
			if r.pokeStreak >= 3 && rand.Float64() < 0.80 {
				pokedForPolicy = false
			} else if r.pokeStreak == 2 && rand.Float64() < 0.55 {
				pokedForPolicy, r.lastPokeReply = false, now
				if expEpoch := r.epoch.Load(); r.mgr.Transport != nil {
					if r.mgr.Stickers != nil && cfg.Sticker.Enabled && r.outboundRemaining(now, cfg.Policy.MaxMsgsPerMin) >= 2 && rand.Float64() < 0.65 {
						intents := [...]string{"无语叹气 别戳了", "气鼓鼓 哈气", "摊手摆烂 懒得理你", "暗中观察 嫌弃"}
						r.dispatchStickerAsync(expEpoch, intents[rand.Intn(len(intents))], "[戳了你]", cfg, nil)
					} else if !sinceRecent(r.lastReversePoke, now, 10*time.Second) {
						r.lastReversePoke = now
						r.schedulePoke(msg.SenderID, secDur(0.8+rand.Float64()*1.2), expEpoch)
					}
				}
			}
		}
	}
	if pokedForPolicy && !sinceRecent(r.lastReversePoke, now, 10*time.Second) && cfg.Policy.Poke.ReverseProb > 0 && rand.Float64() < cfg.Policy.Poke.ReverseProb {
		r.lastReversePoke = now
		r.schedulePoke(msg.SenderID, secDur(1.0+rand.Float64()*1.5), r.epoch.Load())
	}
	return pokedForPolicy, pokeBystander
}

// --- +1 Repeater & System Triggers ---

var (
	likelyBotCmdExact    = strings.Fields("fx poly help ping status")
	likelyBotCmdPrefixes = []string{"/", "!", ".", "！", "。", "bn", "poly ", "fx "}
)

func (r *Room) isObservedBotCommand(txt string, now time.Time) bool {
	return r.botCommandPhrases.has(strings.ToLower(strings.TrimSpace(txt)), now, 6*time.Hour)
}
func isLikelyBotCommandPhrase(txt string) bool {
	low := strings.ToLower(strings.TrimSpace(txt))
	return low == "" || slices.Contains(likelyBotCmdExact, low) || slices.ContainsFunc(likelyBotCmdPrefixes, func(p string) bool { return strings.HasPrefix(low, p) })
}

func (r *Room) tryPlusOne(ctx context.Context, msg *model.Message, cfg *config.Config) plusOneAction {
	txt, now := strings.TrimSpace(msg.PlainText()), time.Now()
	norm := strings.ToLower(txt)
	if runes := []rune(txt); len(runes) < 2 || len(runes) > 24 || strings.Contains(txt, "\n") ||
		isLikelyBotCommandPhrase(txt) || r.isObservedBotCommand(txt, now) || r.isRecentBotPhrase(txt, now) ||
		r.recentPlusOnePhrases.has(norm, now, 3*time.Hour) || isUnsafePlusOnePhrase(txt) {
		r.plusOnePhrase, r.plusOneUsers = "", make(map[string]struct{})
		return plusOneNone
	}
	if txt != r.plusOnePhrase {
		r.plusOnePhrase, r.plusOneUsers = txt, map[string]struct{}{msg.SenderID: {}}
		return plusOneNone
	}
	r.plusOneUsers[msg.SenderID] = struct{}{}
	if len(r.plusOneUsers) < cfg.Policy.PlusOne.MinUsers || sinceRecent(r.lastPlusOne, now, intSec(cfg.Policy.PlusOne.CooldownSec)) {
		return plusOneNone
	}
	roll := rand.Float64()
	r.plusOnePhrase, r.plusOneUsers = "", make(map[string]struct{})
	if roll < cfg.Policy.PlusOne.RepeatProb {
		r.lastPlusOne = now
		r.recentPlusOnePhrases.set(norm, now, 64, 3*time.Hour)
		r.pushPending(cloneMessage(*msg))
		if r.mgr.Transport != nil && r.outboundRemaining(now, cfg.Policy.MaxMsgsPerMin) >= 2 {
			expEpoch, botName, msgCntAtTrig := r.epoch.Load(), r.botDisplayName(cfg), r.msgCount.Load()
			delay := secDur(1.2 + rand.Float64()*2.0)
			useDecisionSafe := r.decisionEnabled(cfg)
			r.mgr.wg.Go(func() {
				safeCtx, safeCancel := context.WithCancel(r.mgr.shutdownCtx)
				defer safeCancel()
				safeCh := make(chan bool, 1)
				if useDecisionSafe {
					go func() { safeCh <- r.checkPlusOneSafe(safeCtx, txt) }()
				} else {
					safeCh <- true
				}
				if !sleepOrCtx(r.mgr.shutdownCtx, delay) || !r.stillValid(expEpoch) || r.msgCount.Load() > msgCntAtTrig+1 {
					return
				}
				select {
				case safe := <-safeCh:
					if !safe {
						return
					}
				case <-time.After(800 * time.Millisecond):
					return
				case <-r.mgr.shutdownCtx.Done():
					return
				}
				if pid, err := r.sendText(r.mgr.shutdownCtx, cfg, 5*time.Second, txt, transport.SendOptions{}); err == nil {
					bm := r.recordBotMessage(r.mgr.shutdownCtx, pid, botName, model.Part{Kind: model.PartText, Text: txt})
					r.post(func() {
						if expEpoch == r.epoch.Load() {
							r.pushPending(bm)
						}
					})
				}
			})
		}
		return plusOneEcho
	}
	if cfg.Policy.PlusOne.BreakProb > 0 && roll < cfg.Policy.PlusOne.RepeatProb+cfg.Policy.PlusOne.BreakProb {
		r.lastPlusOne = now
		r.recentPlusOnePhrases.set(norm, now, 64, 3*time.Hour)
		return plusOneBreak
	}
	if cfg.Policy.PlusOne.TwistProb > 0 && roll < cfg.Policy.PlusOne.RepeatProb+cfg.Policy.PlusOne.BreakProb+cfg.Policy.PlusOne.TwistProb {
		r.lastPlusOne = now
		r.recentPlusOnePhrases.set(norm, now, 64, 3*time.Hour)
		return plusOneTwist
	}
	return plusOneNone
}

var (
	unsafePlusOneKWs    = strings.Fields("前面的尾巴 鸡巴 几把 操你 操死 草泥马 草泥 艹你 肏 死妈 死全家 尼玛 你妈 妈的 傻逼 傻b 煞笔 沙比 猪鼻 弱智 智障 脑残 废物 滚蛋 强奸 围奸 黄片 约炮 卖淫 卖银 性爱 做爱 口交 自慰 射精 高潮 阳痿 奶子 屁股 裸照 色图 涩图 瑟图 裸奔 吃屎 去死 自杀 紫砂 重开")
	unsafeASCIIInsultRe = regexp.MustCompile(`(?i)(?:^|[^a-z0-9])(sb|cnm|nmsl|tmd|rnm|nm|jb|fw)(?:$|[^a-z0-9])`)
)

func isUnsafePlusOnePhrase(txt string) bool {
	low := strings.ToLower(strings.TrimSpace(txt))
	return low == "" || util.ContainsAny(low, unsafePlusOneKWs...) || unsafeASCIIInsultRe.MatchString(low)
}
