package room

import (
	"cmp"
	"regexp"
	"slices"
	"strings"

	"github.com/iMMIQ/fatfish/internal/transport"
	"github.com/iMMIQ/fatfish/internal/util"
)

// AdvisoryDomain classifies explicit advice/guide requests so domain-specific SOP hints
// can be injected on the active turn without ever mutating the KV cache prefix ([msg 0..1]).
type AdvisoryDomain string

const (
	AdvisoryDomainNone    AdvisoryDomain = ""
	AdvisoryDomainGeneral AdvisoryDomain = "general"
	AdvisoryDomainTravel  AdvisoryDomain = "travel"
	AdvisoryDomainFinance AdvisoryDomain = "finance"
	AdvisoryDomainTech    AdvisoryDomain = "tech"
)

var (
	advisoryBanterRe            = regexp.MustCompile(`(?i)^(来点推荐|给点推荐|推荐个屁|推荐个锤子|建议重开|建议直接寄|建议紫砂|建议躺平|建议睡觉|建议摸鱼|啥攻略|什么攻略|群友怎么天天旅游|怎么天天旅游)[？?！!。\s]*$`)
	travelCasualBanterRe        = regexp.MustCompile(`(好吃的群友|你在哪旅游|你最近在哪旅游|你也去旅游|天天旅游|你去过.*吗)`)
	advisoryChoiceRe            = regexp.MustCompile(`(.{2,16})(还是|和|跟|vs|VS)(.{1,20})(哪个好|哪个更|哪个值|哪个稳|哪个强|哪个靠谱|选哪个|买哪个|选谁|买谁|谁更稳|谁更强|谁更好|更好|更稳|更值|更强|更推荐|更划算|怎么选|玩两天|玩一天|玩三天)`)
	structuredLineRe            = regexp.MustCompile(`^(\d+[\.、\)]|[一二三四五六七八九十]+、|[-•·*]\s+|【[^】]{1,20}】|\[[^\]]{1,20}\]|Day\s*\d+|D\d+\b|第\s*\d+\s*[天步点条])`)
	blankLineSepRe              = regexp.MustCompile(`\n\s*\n+`)
	mdHeadingLineRe             = regexp.MustCompile(`^\s*#{1,6}\s+(.+?)\s*#*\s*$`)
	mdBoldRe                    = regexp.MustCompile(`\*\*([^*\n]+?)\*\*`)
	mdUnderscoreRe              = regexp.MustCompile(`__([^_\n]+?)__`)
	mdQuoteLineRe               = regexp.MustCompile(`^\s*>\s?`)
	leakedTranscriptLineRe      = regexp.MustCompile(`^\s*\[\d{1,2}:\d{2}\]\s+[^:：\n]{1,60}\((?:\d{5,15}|你自己)\)\s*[:：]\s*(.*)$`)
	leakedShortTranscriptLineRe = regexp.MustCompile(`^\s*\[\d{1,2}:\d{2}\]\s+([^\s:：\n]{1,18})\s*[:：]\s*(.*)$`)
	leakedBareTimestampLineRe   = regexp.MustCompile(`^\s*\[\d{1,2}:\d{2}\]\s+(.+)$`)
	leakedSyntheticEventRe      = regexp.MustCompile(`^\[(戳了[^\]]*|戳一戳|撤回了[^\]]*|图片[^\]]*|语音[^\]]*|卡片[^\]]*|文件[^\]]*|合并转发[^\]]*)\]$`)
	leakedBracketMentionRe      = regexp.MustCompile(`^\s*\[@[^\]\n]{1,40}\]\s*`)
	leakedQuoteClosedRe         = regexp.MustCompile(`^\s*\[引用\s*[:：][^\]\n]{1,220}\]\s*`)
	leakedQuoteUnclosedRe       = regexp.MustCompile(`^\s*\[引用\s*[:：][^:：\n]{1,40}(?:\(你自己)?[:：]\s*`)
	leakedPseudoToolTagRe       = regexp.MustCompile(`(?i)\[\[\s*[a-z_][a-z0-9_]*\s*[:：][^\]\n]{0,120}\]\]`)
	leakedMetaSkipLineRe        = regexp.MustCompile(`^(?:不是|没|没有)(?:点名|叫|艾特|@)我[，,\s]*(?:不插话|不插嘴|跳过|闭嘴|先潜水|不回复)[。！!]*$`)
	emptyBracketOnlyRe          = regexp.MustCompile(`^[\[\]【】\(\)\s]+$`)

	travelStrongKeywords    = append(strings.Fields("旅游攻略 旅行攻略 打卡攻略 旅游规划 自由行 自驾游 懒人游 跟团游 怎么玩 行程怎么排 路线怎么排 玩几天 玩两天 玩三天 玩四天 玩五天 玩2天 玩3天 玩4天 玩5天 玩6天 玩7天 玩一周 几天游 几日游 一日游 两日游 二日游 三日游 四日游 五日游 去哪玩 去哪里玩 去哪儿玩 去哪里合适 去哪儿合适 适合去哪 适合去哪儿 住哪 住哪里 住哪片区 推荐去的地方 有什么好玩 有啥好玩 有什么好吃 有啥好吃 刷段 捡漏票 甩尾 连程航班 联程航班 里程票 常旅客 itinerary"), "travel guide")
	travelLoyaltyKeywords   = strings.Fields("凯悦 万豪 希尔顿 洲际 茂悦 君悦 柏悦 丽思 康莱德 华尔道夫 房晚 积分房 会籍 环球客 白金 钻卡 里程票 刷段 甩尾 连程航班 联程航班 常旅客 c4 c5 c6 c7 c8 loyalty")
	travelReviseKeywords    = strings.Fields("改一下 换掉 换一个 换一家 去掉 删掉 加一个 再加 改住 第1天 第2天 第3天 第4天 第5天 第一天 第二天 第三天 d1 d2 d3 d4 d5 导出 清单 日历 ics 重新排 重排 渲染")
	travelAdaptLinkKeywords = strings.Fields("帮我改 改成顺路 优化一下 按这个排 把这条 去掉雷店 避雷 重排一下 靠谱吗 靠谱不 行不行 有坑吗 有没有坑 帮看看 帮我看看 拔草 测评 审计 打假 照这个 照着这个 踩雷")
	travelLiveVerifyCues    = strings.Fields("多少钱 什么价 门票 票价 营业时间 几点开 几点关 周几闭馆 闭馆 预约 放票 签证 免签 电子签 落地签 过境签 退税 新规 政策 通票 jrpass jr pass 新干线 高铁 航班 机票 酒店 价格 还在不在 开不开 倒闭")
	travelTopicKeywords     = append(strings.Fields("旅游 旅行 出游 旅居 行程 路线 攻略 景点 景区 打卡 特种兵 躺平一周 呆一周 待一周 酒店 民宿 房晚 青旅 度假村 温泉 洗浴 汤泉 水疗 凯悦 万豪 希尔顿 洲际 茂悦 君悦 柏悦 丽思 康莱德 华尔道夫 美食 好吃的 必吃 必吃榜 餐厅 饭店 餐馆 馆子 苍蝇馆子 探店 夜市 小吃 宵夜 早茶 特产 到店 机票 航班 航司 转机 连程 联程 延误险 高铁站 火车站 机场 签证 免签 落地签 过境签 退税 周游券 通票 日券 新干线 西瓜卡 jrpass 租车 自驾 极光 红叶 滑雪 海岛 邮轮 赶海 露营 古镇 博物馆"), "jr pass")
	travelAskCues           = strings.Fields("推荐 点评 锐评 评价 测评 避坑 踩坑 防坑 注意事项 哪家 哪个 哪里 哪儿 有什么 有啥 吃啥 吃什么 必吃 玩啥 怎么 怎样 如何 咋 合适 划算 值得 强 好不好 怎么样 靠谱 还是 没想好 多少钱 开销 预算 费用 花费 价格 成本 规划 安排 计划 排 政策 手续费 规定 规则 可以吗 行不行 能不能 能吗 帮我 帮看 帮查 请问 求 ? ？")
	advisoryStrongKeywords  = append(strings.Fields("攻略 路线 行程 怎么玩 怎么选 选哪个 买哪个 推荐个 推荐一款 求推荐 选购 选购指南 值不值得 值得买 性价比 横评 对比一下 哪个好 帮我选 帮我挑 避坑 踩坑 防坑 注意事项 配装 配置单 装机 出装 加点 阵容 怎么打 过关 打法 教程 步骤 怎么搞 怎么搭 怎么配 怎么装 怎么解决 怎么修 排查 报错 故障 优化方案 架构 方案 建议 规划 清单 预算 财报 前瞻 基本面 估值 市盈率 盈利能力 分析下 分析一下 看涨还是看跌 抄底 总结一下 recommend guide itinerary compare troubleshoot"), "which one")
	advisoryFollowupHints   = strings.Fields("预算 加钱 便宜 换一个 换一家 还有吗 还有别的 如果 那 不要 不去 跳过 带老人 带爸妈 带娃 情侣 一个人 单人 特种兵 躺平 不换酒店 加一个 再加 几天 顺路 酒店 机票 高铁 直飞 红眼 延误险 转机 最推荐 片区 吃什么 吃啥 必吃 停车 几号线 地铁 显卡 内存 接口 尺寸 重量 续航 报错 日志 还是不行 改完 下一步 具体 详细 展开 对比 表格")
	deepAdvisoryCues        = append(strings.Fields("攻略 行程 路线 规划 怎么玩 几天 几日 一日游 两日游 二日游 三日游 四日游 五日游 横评 对比 配置 组合 前瞻 财报 板块 分析 排查 报错 故障 架构 方案 配装 配置单 教程 步骤 预算多少 开销多少 推荐个 推荐一款 求推荐 史低推荐 怎么选 选哪个 买哪个 靠谱吗 审计 打假 详细 展开"), "travel guide")
	nonTravelDomainKeywords = strings.Fields("显卡 显示器 内存 主板 固态 硬盘 cpu gpu docker nginx linux 报错 代码 编译 接口 配装 出装 阵容 副本 耳机 手机 电脑 路由器")
	financeDomainKeywords   = strings.Fields("财报 前瞻 基本面 估值 市盈率 pe pb roe 盈利能力 业绩 看涨 看跌 抄底 止盈 止损 持仓 仓位 基金 etf 指数 美股 港股 a股 创业板 科创板 恒生 恒科 纳指 标普 美联储 议息 降息 加息 利率 cpi 非农 汇率 国债 通胀 黄金 原油 btc eth sol 币圈 盘前 夜盘 市值 股价 股票 个股 券商 板块 大盘 分红 股息 回购 老三板 退市 摘牌 面值退 仙股 确权 期权 交割")
	techDomainKeywords      = strings.Fields("docker nginx linux ubuntu alpine systemd k8s kubernetes ssh ssl tls dns 报错 故障 排查 崩溃 日志 栈溢出 内存泄漏 死锁 并发 协程 编译 依赖 镜像 容器 反代 端口 代理 隧道 防火墙 数据库 sqlite postgres mysql redis 索引 慢查询 sql api 接口 鉴权 golang python rust typescript react vue git rebase merge 架构 性能 压测 延迟 优化方案 troubleshoot")
	factVerifyTopicKeywords = append(strings.Fields("美联储 议息 降息 加息 利率 cpi 非农 汇率 国债 通胀 美股 港股 a股 夜盘 盘前 btc eth 市盈率 市值 持仓 老三板 退市 摘牌 仙股 显卡 rtx 5090 5080 4090 b200 h100 h200 m4 凯悦 万豪 希尔顿 洲际 房晚 等级 c4 c5 c6 c7 c8"), "pro 6000", "mac mini")
	factVerifyAskCues       = strings.Fields("多少钱 多少 什么价 报价 现价 行情 现在 最新 今年 目前 周期 降了吗 加了吗 几级 哪档 几个点 起步 一晚 怎么查 怎么买 怎么卖 门槛 规则 区别 是不是 还在 还有 为什么 原因 怎么看 如何 看涨 看跌 ? ？")
	longAskCues             = strings.Fields("怎么 如何 怎样 请问 帮忙 帮看 有啥 有什么 求")
	scheduleLabels          = strings.Fields("上午 下午 中午 晚上 傍晚 清晨 凌晨 出发 抵达 入住 退房 午餐 晚餐 早餐 交通 路线 行程 景点 酒店")
	guideTitleSeps          = []string{"：", ":", "。", "！", "!", "，", ","}
)

// DetectAdvisoryIntent identifies explicit guide, recommendation, buying-advice, or troubleshooting turns.
func DetectAdvisoryIntent(text, trigKind string, inAdvisoryThread bool) bool {
	return DetectAdvisoryDomainWithPrev(text, trigKind, inAdvisoryThread, AdvisoryDomainGeneral) != AdvisoryDomainNone
}

// DetectAdvisoryDomainWithPrev preserves the active advisory sub-domain (e.g. travel) across short follow-ups.
func DetectAdvisoryDomainWithPrev(text, trigKind string, inAdvisoryThread bool, prevDomain AdvisoryDomain) AdvisoryDomain {
	if trigKind != "mention" && trigKind != "reply" && trigKind != "dm" && trigKind != "thread" {
		return AdvisoryDomainNone
	}
	clean := strings.TrimSpace(text)
	if clean == "" || advisoryBanterRe.MatchString(clean) {
		return AdvisoryDomainNone
	}
	runeLen, low := len([]rune(clean)), strings.ToLower(clean)
	dom := detectFreshAdvisoryDomain(clean, low, runeLen)
	if !inAdvisoryThread || trigKind == "dm" {
		return dom
	}
	if dom == AdvisoryDomainGeneral && prevDomain == AdvisoryDomainTravel && !util.ContainsAny(low, nonTravelDomainKeywords...) {
		return AdvisoryDomainTravel
	}
	if dom == AdvisoryDomainGeneral && (prevDomain == AdvisoryDomainFinance || prevDomain == AdvisoryDomainTech) {
		return prevDomain
	}
	if dom != AdvisoryDomainNone {
		return dom
	}
	if runeLen >= 4 && (util.ContainsAny(low, advisoryFollowupHints...) || (runeLen >= 6 && strings.ContainsAny(clean, "?？"))) {
		if prevDomain == AdvisoryDomainTravel || util.ContainsAny(low, travelTopicKeywords...) {
			return AdvisoryDomainTravel
		}
		if prevDomain == AdvisoryDomainFinance || util.ContainsAny(low, financeDomainKeywords...) {
			return AdvisoryDomainFinance
		}
		if prevDomain == AdvisoryDomainTech || util.ContainsAny(low, techDomainKeywords...) {
			return AdvisoryDomainTech
		}
		return AdvisoryDomainGeneral
	}
	return AdvisoryDomainNone
}

func detectFreshAdvisoryDomain(clean, low string, runeLen int) AdvisoryDomain {
	if runeLen < 5 {
		return AdvisoryDomainNone
	}
	isTravelBanter := travelCasualBanterRe.MatchString(clean)
	hasTravelTopic := !isTravelBanter && util.ContainsAny(low, travelTopicKeywords...)
	if !isTravelBanter && (util.ContainsAny(low, travelStrongKeywords...) ||
		(hasTravelTopic && (util.ContainsAny(low, travelAskCues...) || advisoryChoiceRe.MatchString(clean)))) {
		return AdvisoryDomainTravel
	}
	if util.ContainsAny(low, advisoryStrongKeywords...) || advisoryChoiceRe.MatchString(clean) ||
		(util.ContainsAny(low, factVerifyTopicKeywords...) && util.ContainsAny(low, factVerifyAskCues...)) ||
		(runeLen >= 22 && strings.ContainsAny(clean, "?？") && util.ContainsAny(low, longAskCues...)) {
		if hasTravelTopic {
			return AdvisoryDomainTravel
		}
		if util.ContainsAny(low, financeDomainKeywords...) {
			return AdvisoryDomainFinance
		}
		if util.ContainsAny(low, techDomainKeywords...) {
			return AdvisoryDomainTech
		}
		return AdvisoryDomainGeneral
	}
	return AdvisoryDomainNone
}

// SanitizeReplyMarkdown strips raw Markdown syntax, unescapes stray literal `\n` sequences,
// and removes leaked chat-log prefixes, synthetic [@Name] markers, and skip-rule narrations.
func SanitizeReplyMarkdown(text string) string {
	return SanitizeReplyMarkdownForBot(text, "")
}

// SanitizeReplyMarkdownForBot also strips a leaked "<botName>:" speaker prefix on line 1
// and isolated single-line "[HH:MM] " chat-log timestamps while preserving multi-line itineraries.
func SanitizeReplyMarkdownForBot(text, botName string) string {
	if text = strings.TrimSpace(text); text == "" {
		return ""
	}
	botName = strings.TrimSpace(botName)
	lines := strings.Split(text, "\n")
	bareTSCount := 0
	for _, rawLine := range lines {
		if leakedBareTimestampLineRe.MatchString(rawLine) && !leakedTranscriptLineRe.MatchString(rawLine) && !leakedShortTranscriptLineRe.MatchString(rawLine) {
			bareTSCount++
		}
	}
	outLines := make([]string, 0, len(lines))
	inCode := false
	for _, rawLine := range lines {
		if isFence := strings.HasPrefix(strings.TrimSpace(rawLine), "```"); isFence || inCode {
			if isFence {
				inCode = !inCode
			}
			outLines = append(outLines, rawLine)
			continue
		}
		for _, ln := range strings.Split(unescapeLiteralNewlines(rawLine), "\n") {
			rest, stripped := "", false
			if m := leakedTranscriptLineRe.FindStringSubmatch(ln); len(m) == 2 {
				rest, stripped = strings.TrimSpace(m[1]), true
			} else if m := leakedShortTranscriptLineRe.FindStringSubmatch(ln); len(m) == 3 && !slices.Contains(scheduleLabels, strings.TrimSpace(m[1])) {
				rest, stripped = strings.TrimSpace(m[2]), true
			} else if bareTSCount == 1 {
				if m := leakedBareTimestampLineRe.FindStringSubmatch(ln); len(m) == 2 {
					rest, stripped = strings.TrimSpace(m[1]), true
				}
			}
			if stripped {
				if rest == "" || leakedSyntheticEventRe.MatchString(rest) {
					continue
				}
				ln = rest
			}
			if len(outLines) == 0 && botName != "" {
				tr := strings.TrimSpace(ln)
				for _, sep := range []string{"：", ":"} {
					if after, ok := strings.CutPrefix(tr, botName+sep); ok {
						if trimmedAfter := strings.TrimSpace(after); trimmedAfter != "" {
							ln = trimmedAfter
						}
						break
					}
				}
			}
			origEmpty := strings.TrimSpace(ln) == ""
			ln = leakedBracketMentionRe.ReplaceAllString(ln, "")
			if leakedQuoteClosedRe.MatchString(ln) {
				ln = leakedQuoteClosedRe.ReplaceAllString(ln, "")
			} else if leakedQuoteUnclosedRe.MatchString(ln) {
				ln = leakedQuoteUnclosedRe.ReplaceAllString(ln, "")
			}
			ln = leakedPseudoToolTagRe.ReplaceAllString(ln, "")
			if tr := strings.TrimSpace(ln); (!origEmpty && tr == "") || leakedSyntheticEventRe.MatchString(tr) || leakedMetaSkipLineRe.MatchString(tr) {
				continue
			}
			if m := mdHeadingLineRe.FindStringSubmatch(ln); len(m) == 2 {
				if h := strings.TrimSpace(mdBoldRe.ReplaceAllString(m[1], "$1")); h != "" {
					if !strings.HasPrefix(h, "【") {
						h = "【" + h + "】"
					}
					outLines = append(outLines, h)
					continue
				}
			}
			outLines = append(outLines, mdUnderscoreRe.ReplaceAllString(mdBoldRe.ReplaceAllString(mdQuoteLineRe.ReplaceAllString(ln, ""), "$1"), "$1"))
		}
	}
	if res := strings.TrimSpace(strings.Join(outLines, "\n")); res != "" && !emptyBracketOnlyRe.MatchString(res) {
		return res
	}
	return ""
}

func unescapeLiteralNewlines(line string) string {
	if !strings.Contains(line, `\n`) {
		return line
	}
	var b strings.Builder
	b.Grow(len(line))
	inBacktick := false
	for i := 0; i < len(line); i++ {
		if ch := line[i]; ch == '`' {
			inBacktick = !inBacktick
			b.WriteByte(ch)
		} else if !inBacktick && ch == '\\' && i+1 < len(line) && line[i+1] == 'n' &&
			!(i > 0 && line[i-1] == '\\') &&
			!(i >= 2 && line[i-1] == ':' && ((line[i-2] >= 'A' && line[i-2] <= 'Z') || (line[i-2] >= 'a' && line[i-2] <= 'z'))) &&
			!(i+2 < len(line) && line[i+2] >= 'a' && line[i+2] <= 'z' && strings.ContainsRune(line[i+2:], '\\')) {
			b.WriteByte('\n')
			i++
		} else {
			b.WriteByte(ch)
		}
	}
	return b.String()
}

// AdvisoryDepth separates single-point quick lookups, multi-turn follow-ups, and full deep guides
// so advisory turns stay conversational instead of firing a heavy report template on every question.
type AdvisoryDepth string

const (
	AdvisoryDepthDeep     AdvisoryDepth = "deep"
	AdvisoryDepthLight    AdvisoryDepth = "light"
	AdvisoryDepthFollowup AdvisoryDepth = "followup"
)

// ClassifyAdvisoryDepth determines whether an advisory turn should use a concise quick-answer,
// conversational follow-up, or full structured guide prompt.
func ClassifyAdvisoryDepth(text string, hasLink bool, domain, prevDomain AdvisoryDomain, routeTier string, routeTierProb, seriousness float64, routeOK bool) AdvisoryDepth {
	if domain == AdvisoryDomainNone {
		return AdvisoryDepthLight
	}
	clean := strings.TrimSpace(text)
	low := strings.ToLower(clean)
	runeLen := len([]rune(clean))

	if domain == AdvisoryDomainTravel {
		sub := DetectTravelSubIntent(clean, hasLink)
		if sub == TravelSubAdaptLink || sub == TravelSubRevise {
			return AdvisoryDepthDeep
		}
		if sub == TravelSubItinerary && (prevDomain != AdvisoryDomainTravel || runeLen >= 18) {
			return AdvisoryDepthDeep
		}
	}

	if prevDomain != AdvisoryDomainNone && prevDomain == domain {
		if !hasLink && !util.ContainsAny(low, "重新排", "重排", "完整攻略", "详细攻略", "从头排") {
			return AdvisoryDepthFollowup
		}
	}

	if hasLink || util.ContainsAny(low, deepAdvisoryCues...) {
		return AdvisoryDepthDeep
	}
	if routeOK {
		if routeTier == "low" && (routeTierProb >= 0.50 || seriousness < 1.50) {
			return AdvisoryDepthLight
		}
		if routeTier != "medium" && seriousness < 1.40 {
			return AdvisoryDepthLight
		}
		return AdvisoryDepthDeep
	}
	if runeLen <= 24 {
		return AdvisoryDepthLight
	}
	return AdvisoryDepthDeep
}

// ExtractGuideTitle derives a concise forward-card title from guide text, defaulting to travel framing.
func ExtractGuideTitle(text, botName string) string {
	return ExtractGuideTitleForDomain(text, botName, AdvisoryDomainTravel)
}

var guideTitleSkipPrefixes = []string{"避坑", "注意", "核心判断", "先说结论", "结论先", "先给结论", "直接上结论", "直接说", "默认按", "两条避坑"}

// ExtractGuideTitleForDomain derives a domain-appropriate forward-card title without labeling
// finance/tech/general answers as travel guides.
func ExtractGuideTitleForDomain(text, botName string, domain AdvisoryDomain) string {
	botName = cmp.Or(strings.TrimSpace(botName), "fatfish")
	lines := nonEmptyLines(SanitizeReplyMarkdown(text))
	skipTitle := func(cand string) bool {
		for _, pfx := range guideTitleSkipPrefixes {
			if strings.HasPrefix(cand, pfx) {
				return true
			}
		}
		return false
	}
	for _, ln := range lines {
		if rest, ok := strings.CutPrefix(ln, "【"); ok {
			if cand, _, ok := strings.Cut(rest, "】"); ok {
				if cand = strings.TrimSpace(cand); len([]rune(cand)) >= 4 && len([]rune(cand)) <= 18 && !skipTitle(cand) {
					return botName + " · " + cand
				}
			}
		}
	}
	if len(lines) > 0 {
		for _, sep := range guideTitleSeps {
			if prefix, _, ok := strings.Cut(lines[0], sep); ok {
				if prefix = strings.TrimSpace(prefix); len([]rune(prefix)) >= 5 && len([]rune(prefix)) <= 18 && !skipTitle(prefix) {
					return botName + " · " + prefix
				}
			}
		}
	}
	switch domain {
	case AdvisoryDomainTravel:
		return botName + " · 行程攻略"
	case AdvisoryDomainFinance:
		return botName + " · 盘面笔记"
	case AdvisoryDomainTech:
		return botName + " · 排错笔记"
	default:
		return botName + " · 详细整理"
	}
}

// IsStructuredReply reports whether text is a structured multi-point guide/advice reply.
func IsStructuredReply(text string) bool {
	if text = strings.TrimSpace(text); text == "" {
		return false
	}
	if strings.Contains(text, "```") || containsMarkdownTable(text) {
		return true
	}
	lines := nonEmptyLines(text)
	hits := 0
	for _, line := range lines {
		if structuredLineRe.MatchString(line) {
			hits++
		}
	}
	return hits >= 2 || (len([]rune(text)) > 120 && len(lines) >= 4)
}

// TravelSubIntent refines an active travel advisory request so buildTurnModeTag can pick the right tools.
type TravelSubIntent string

const (
	TravelSubItinerary TravelSubIntent = "itinerary"
	TravelSubLoyalty   TravelSubIntent = "loyalty"
	TravelSubRevise    TravelSubIntent = "revise_trip"
	TravelSubAdaptLink TravelSubIntent = "adapt_link"
	TravelSubGeneral   TravelSubIntent = "general"
)

// DetectTravelSubIntent classifies travel sub-intent for sharper SOP/tool selection.
func DetectTravelSubIntent(text string, hasLinkOrForward bool) TravelSubIntent {
	low := strings.ToLower(strings.TrimSpace(text))
	if low == "" {
		return TravelSubGeneral
	}
	if util.ContainsAny(low, travelLoyaltyKeywords...) {
		return TravelSubLoyalty
	}
	if hasLinkOrForward && util.ContainsAny(low, travelAdaptLinkKeywords...) {
		return TravelSubAdaptLink
	}
	if util.ContainsAny(low, travelReviseKeywords...) {
		return TravelSubRevise
	}
	if util.ContainsAny(low, travelStrongKeywords...) || strings.Contains(low, "行程") || strings.Contains(low, "路线") || strings.Contains(low, "攻略") {
		return TravelSubItinerary
	}
	return TravelSubGeneral
}

// NeedsLiveTravelVerify reports whether a travel question touches volatile facts (prices, hours, visas, bookings).
func NeedsLiveTravelVerify(text string) bool {
	return util.ContainsAny(strings.ToLower(strings.TrimSpace(text)), travelLiveVerifyCues...)
}

// BuildForwardGuide packages a long group guide/advice reply into a crisp lead-in plus forward nodes.
func BuildForwardGuide(text, botName, botID string) (leadIn string, nodes []transport.ForwardNode) {
	return BuildForwardGuideForDomain(text, botName, botID, AdvisoryDomainTravel, false)
}

// BuildForwardGuideWithMedia packages a long group guide/advice reply while acknowledging attached charts/maps.
func BuildForwardGuideWithMedia(text, botName, botID string, hasMedia bool) (leadIn string, nodes []transport.ForwardNode) {
	return BuildForwardGuideForDomain(text, botName, botID, AdvisoryDomainTravel, hasMedia)
}

// BuildForwardGuideForDomain packages a long group reply into a natural, domain-aware lead-in plus forward nodes.
func BuildForwardGuideForDomain(text, botName, botID string, domain AdvisoryDomain, hasMedia bool) (leadIn string, nodes []transport.ForwardNode) {
	if text = SanitizeReplyMarkdown(text); text == "" {
		return "", nil
	}
	botName, sections := cmp.Or(strings.TrimSpace(botName), "fatfish"), splitGuideSections(text)
	firstLine, _, _ := strings.Cut(sections[0], "\n")
	leadIn = clipNaturalLead(strings.TrimSpace(firstLine), 76) + forwardLeadSuffix(domain, hasMedia)
	if len(sections) > 10 {
		sections = append(sections[:9], strings.Join(sections[9:], "\n\n"))
	}
	nodes = make([]transport.ForwardNode, len(sections))
	for i, sec := range sections {
		nodes[i] = transport.ForwardNode{SenderID: botID, SenderName: botName, Text: sec}
	}
	return leadIn, nodes
}

func forwardLeadSuffix(domain AdvisoryDomain, hasMedia bool) string {
	if hasMedia {
		switch domain {
		case AdvisoryDomainTravel:
			return "\n图发了，具体路线和细项折在上面卡片里"
		case AdvisoryDomainFinance:
			return "\n图发了，完整数据和展开折在上面卡片里"
		case AdvisoryDomainTech:
			return "\n图发了，完整排查和细节折在上面卡片里"
		default:
			return "\n图发了，展开内容折在上面卡片里"
		}
	}
	switch domain {
	case AdvisoryDomainTravel:
		return "\n字有点多，完整攻略我折在上面卡片里了"
	case AdvisoryDomainFinance:
		return "\n字有点多，详细数据和展开折在上面卡片里了"
	case AdvisoryDomainTech:
		return "\n字有点多，详细排查和步骤折在上面卡片里了"
	default:
		return "\n字有点多，展开内容折在上面卡片里了"
	}
}

// clipNaturalLead trims a forward-card lead-in at a natural sentence or clause boundary
// instead of awkwardly truncating mid-word with "...".
func clipNaturalLead(s string, maxRunes int) string {
	rn := []rune(strings.TrimSpace(s))
	if len(rn) <= maxRunes {
		return string(rn)
	}
	limit := min(len(rn), maxRunes)
	minKeep := min(22, limit/2)
	for i := limit - 1; i >= minKeep; i-- {
		switch rn[i] {
		case '。', '！', '？', '!', '?':
			return strings.TrimSpace(string(rn[:i+1]))
		}
	}
	for i := limit - 1; i >= minKeep; i-- {
		switch rn[i] {
		case '；', '，', ';', ',':
			return strings.TrimSpace(string(rn[:i]))
		}
	}
	return util.ClipRunes(string(rn), maxRunes)
}

func splitGuideSections(text string) []string {
	if paras := nonEmptyStrings(blankLineSepRe.Split(text, -1)); len(paras) >= 2 {
		return paras
	}
	lines := nonEmptyLines(text)
	if len(lines) <= 3 {
		return []string{text}
	}
	var groups, cur []string
	for i, ln := range lines {
		isHeading := strings.HasPrefix(ln, "【") || strings.HasPrefix(ln, "避坑") ||
			strings.HasPrefix(ln, "总结") || strings.HasPrefix(ln, "注意") || structuredLineRe.MatchString(ln)
		if i > 0 && isHeading && len(cur) > 0 && len([]rune(strings.Join(cur, "\n"))) >= 45 {
			groups, cur = append(groups, strings.Join(cur, "\n")), nil
		}
		cur = append(cur, ln)
	}
	return append(groups, strings.Join(cur, "\n"))
}

func nonEmptyStrings(raw []string) []string {
	out := make([]string, 0, len(raw))
	for _, s := range raw {
		if t := strings.TrimSpace(s); t != "" {
			out = append(out, t)
		}
	}
	return out
}

func nonEmptyLines(s string) []string { return nonEmptyStrings(strings.Split(s, "\n")) }
