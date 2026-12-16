package onebot

import (
	"regexp"
	"strings"
)

// qqFaceNames maps common QQ native face IDs to concise Chinese descriptions
// so the model perceives sarcasm, amusement, sweat-drop, doge, melon-eating, etc.
var qqFaceNames = map[string]string{
	"0": "惊讶", "1": "撇嘴", "2": "色", "4": "得意", "5": "流泪", "6": "害羞", "7": "闭嘴", "8": "睡", "9": "大哭", "10": "尴尬", "11": "发怒", "12": "调皮", "13": "呲牙",
	"14": "微笑", "15": "难过", "16": "酷", "18": "抓狂", "19": "吐", "20": "偷笑", "21": "可爱", "22": "白眼", "23": "傲慢", "25": "困", "26": "惊恐", "27": "流汗", "28": "憨笑",
	"29": "悠闲", "30": "奋斗", "31": "咒骂", "32": "疑问", "33": "嘘", "34": "晕", "36": "衰", "37": "骷髅", "38": "敲打", "39": "再见", "46": "猪头", "49": "拥抱", "53": "蛋糕",
	"63": "玫瑰", "66": "爱心", "67": "心碎", "74": "太阳", "75": "月亮", "76": "赞", "77": "踩", "78": "握手", "79": "胜利", "85": "飞吻", "96": "冷汗", "97": "擦汗", "98": "抠鼻",
	"99": "鼓掌", "100": "糗大了", "101": "坏笑", "102": "左哼哼", "103": "右哼哼", "104": "哈欠", "105": "鄙视", "106": "委屈", "107": "快哭了", "108": "阴险", "109": "亲亲", "111": "可怜",
	"112": "菜刀", "120": "菜刀", "123": "爱情", "124": "OK", "144": "喝彩", "147": "棒棒糖", "172": "眨眼睛", "173": "泪奔", "174": "无奈", "175": "卖萌", "176": "小纠结", "177": "喷血",
	"178": "斜眼笑", "179": "doge", "181": "戳一戳", "182": "笑哭", "183": "我最美", "187": "幽灵", "212": "托腮", "262": "脑阔疼", "264": "捂脸", "265": "辣眼睛", "266": "哦哟", "267": "头秃",
	"268": "问号脸", "269": "暗中观察", "270": "emm", "271": "吃瓜", "272": "呵呵哒", "273": "我酸了", "274": "太南了", "276": "敬礼", "277": "汪汪", "278": "汗", "279": "打脸", "280": "击掌",
	"281": "无眼笑", "282": "敬礼", "283": "狂笑", "284": "面无表情", "285": "摸鱼", "286": "魔鬼笑", "287": "哦", "289": "睁眼", "290": "敲开心", "293": "摸鱼", "294": "期待", "295": "拿到红包",
	"297": "拜谢", "298": "元宝", "299": "牛啊", "305": "右亲亲", "306": "牛气冲天", "307": "喵喵", "311": "打call", "312": "变形", "314": "仔细分析", "315": "加油", "317": "菜汪", "318": "崇拜",
	"319": "比心", "320": "庆祝", "324": "吃糖", "325": "惊吓", "326": "生气", "332": "举牌", "333": "烟花", "337": "花朵脸", "338": "我想开了", "339": "舔屏", "341": "打招呼", "342": "酸Q",
	"343": "我方了", "344": "大怨种", "346": "你真棒棒", "349": "坚强", "350": "贴贴", "351": "敲敲", "352": "咦", "353": "拜托", "355": "耶", "356": "666", "357": "裂开", "424": "续火",
}

// outboundFaceIDs maps curated natural QQ native face aliases to OneBot face IDs.
var outboundFaceIDs = map[string]string{
	"doge": "179", "狗头": "179", "捂脸": "264", "流汗": "27", "冷汗": "96", "擦汗": "97", "汗": "278",
	"吃瓜": "271", "笑哭": "182", "斜眼笑": "178", "偷笑": "20", "坏笑": "101", "暗中观察": "269", "思考": "269",
	"托腮": "212", "无奈": "174", "无语": "174", "白眼": "22", "裂开": "357", "赞": "76", "比心": "319",
	"委屈": "106", "困": "25", "疑问": "32", "敲打": "38", "摸鱼": "285", "敲开心": "290", "加油": "315",
	"贴贴": "350", "害羞": "6", "得意": "4", "撇嘴": "1", "惊讶": "0", "可怜": "111", "狂笑": "283", "666": "356",
}

var outboundFaceTagRe = regexp.MustCompile(`(?i)\[\s*face\s*[:：]\s*([^\]\n]{1,16}?)\s*\]`)

// formatQQFace renders a OneBot face segment into a concise Chinese tag like "[表情:doge]".
func formatQQFace(id, faceText string) string {
	if ft := strings.TrimPrefix(strings.TrimSpace(faceText), "/"); ft != "" {
		return "[表情:" + ft + "]"
	}
	if id = strings.TrimSpace(id); id == "" {
		return ""
	}
	if name, ok := qqFaceNames[id]; ok {
		return "[表情:" + name + "]"
	}
	return "[表情#" + id + "]"
}

// LookupOutboundFaceID resolves a curated face alias to its OneBot face ID.
func LookupOutboundFaceID(name string) string {
	return outboundFaceIDs[strings.ToLower(strings.TrimSpace(name))]
}

// ParseOutboundFaceSegments splits inline [face:xxx] tags into OneBot text + face segments
// (capped at 2 faces per bubble; unknown tags are stripped cleanly so raw brackets never leak).
func ParseOutboundFaceSegments(text string) []map[string]any {
	matches := outboundFaceTagRe.FindAllStringSubmatchIndex(text, -1)
	if len(matches) == 0 {
		return []map[string]any{seg("text", map[string]any{"text": text})}
	}
	const maxFaces = 2
	var segs []map[string]any
	appendText := func(s string) {
		if s == "" {
			return
		}
		if n := len(segs); n > 0 && segs[n-1]["type"] == "text" {
			data := segs[n-1]["data"].(map[string]any)
			data["text"] = data["text"].(string) + s
			return
		}
		segs = append(segs, seg("text", map[string]any{"text": s}))
	}
	last, faces := 0, 0
	for _, m := range matches {
		appendText(text[last:m[0]])
		if faces < maxFaces {
			if id := LookupOutboundFaceID(text[m[2]:m[3]]); id != "" {
				segs = append(segs, seg("face", map[string]any{"id": id}))
				faces++
			}
		}
		last = m[1]
	}
	appendText(text[last:])
	if len(segs) == 0 {
		return []map[string]any{seg("text", map[string]any{"text": strings.TrimSpace(outboundFaceTagRe.ReplaceAllString(text, ""))})}
	}
	return segs
}
