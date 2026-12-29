package memory

import (
	"cmp"
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/iMMIQ/fatfish/internal/infer"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/util"
)

const maxDistillGateQuestions = 40

var distillFactGateCriteria = map[string]string{
	"enduring_fact":          "Serious, genuine, enduring personal trait (resident city, job, expertise, hobby, gear, stable preference) clearly supported by this member's actual messages.",
	"ephemeral_event":        "Real short-term plan, upcoming trip, temporary trade/position, job interview, or one-time event relevant for only 1~2 weeks (belongs in RecentEvents, not permanent profile).",
	"sarcasm_or_joke":        "Sarcasm, trolling, boasting, roleplay, meme banter, hypothetical, or humorous exaggeration not literally true.",
	"nickname_echo":          "Only lifted from the member's joking/dated display nickname or another speaker's remark, not stated or confirmed by this member.",
	"sensitive_privacy_drop": "Medical/mental-health/physical symptoms/medication, NSFW/sexual/vulgar content, personal secrets, or meaningless noise that must be dropped.",
}

// gateDistillExtraction verifies candidate profile facts, jokes, and lore against the raw window transcript
// in a single batched Gemini Decisions API pass, dropping sarcasm/privacy noise and routing ephemeral plans cleanly.
func (s *Service) gateDistillExtraction(
	ctx context.Context,
	ch model.ChannelID,
	transcript string,
	ext *EpisodeExtraction,
	validSenders map[string]string,
	uniqueNameToID map[string]string,
	botIDs map[string]bool,
) {
	if s.hub == nil || !s.hub.CanDecide() || ext == nil {
		return
	}
	if len(ext.CandidateFacts) == 0 && len(ext.CandidateJokes) == 0 && len(ext.CandidateLore) == 0 {
		return
	}

	qs := make(map[string]infer.DecisionQuestion, len(ext.CandidateFacts)+len(ext.CandidateJokes)+len(ext.CandidateLore))
	factKey := make(map[int]string, len(ext.CandidateFacts))
	jokeKey := make(map[int]string, len(ext.CandidateJokes))
	loreKey := make(map[int]string, len(ext.CandidateLore))

	labelOf := func(rawID string) (string, bool) {
		id := normalizeDistillMemberID(rawID, validSenders, uniqueNameToID)
		if id == "" || botIDs[id] {
			return "", false
		}
		if dn := strings.TrimSpace(validSenders[id]); dn != "" {
			return dn + "(u_" + id + ")", true
		}
		return "u_" + id, true
	}

	for i, cf := range ext.CandidateFacts {
		if len(qs) >= maxDistillGateQuestions {
			break
		}
		txt := strings.TrimSpace(cf.Fact)
		lbl, ok := labelOf(cf.MemberID)
		if !ok || txt == "" {
			continue
		}
		k := "f_" + strconv.Itoa(i)
		factKey[i] = k
		qs[k] = infer.ChoiceQ(
			fmt.Sprintf("Verify candidate profile fact for %s: %q (slot=%s). Based strictly on what %s actually said in the chat transcript above, classify this candidate:", lbl, txt, cmp.Or(cf.Slot, "auto"), lbl),
			distillFactGateCriteria,
		)
	}
	for i, cj := range ext.CandidateJokes {
		if len(qs) >= maxDistillGateQuestions {
			break
		}
		txt := strings.TrimSpace(cj.Joke)
		lbl, ok := labelOf(cj.MemberID)
		if !ok || txt == "" {
			continue
		}
		k := "j_" + strconv.Itoa(i)
		jokeKey[i] = k
		qs[k] = infer.NoulQ(
			fmt.Sprintf("Is %q a clean, harmless, recognizable personal meme or catchphrase for %s evidenced in the transcript (NOT vulgar/NSFW, NOT insulting, NOT a boring generic sentence)?", txt, lbl),
		)
	}
	for i, cl := range ext.CandidateLore {
		if len(qs) >= maxDistillGateQuestions {
			break
		}
		term, meaning := strings.TrimSpace(cl.Term), strings.TrimSpace(cl.Meaning)
		if term == "" || meaning == "" {
			continue
		}
		k := "l_" + strconv.Itoa(i)
		loreKey[i] = k
		qs[k] = infer.NoulQ(
			fmt.Sprintf("Is %q (meaning: %q) a genuine group-specific inside joke, slang term, or recurring nickname clearly evidenced in the transcript (NOT ordinary everyday Chinese words, NOT generic internet memes, NOT hallucinated)?", term, meaning),
		)
	}
	if len(qs) == 0 {
		return
	}

	resp, err := s.hub.Decide(ctx, infer.DecisionRequest{
		InputText:       util.ClipRunes(transcript, 4500),
		Questions:       qs,
		Timeout:         10 * time.Second,
		FallbackTimeout: 20 * time.Second,
		Background:      true,
	})
	if err != nil {
		s.log.Debug("distill decision gate failed, keeping heuristic filters", "channel", ch, "err", err)
		return
	}

	var keptFacts []struct {
		MemberID string `json:"member_id"`
		Slot     string `json:"slot,omitempty"`
		Fact     string `json:"fact"`
		Serious  bool   `json:"serious"`
	}
	factsDropped, factsRoutedEvent, jokesDropped, loreDropped := 0, 0, 0, 0

	for i, cf := range ext.CandidateFacts {
		k, checked := factKey[i]
		if !checked {
			keptFacts = append(keptFacts, cf)
			continue
		}
		choice, _, _, ok := resp.Choice(k)
		if !ok {
			keptFacts = append(keptFacts, cf)
			continue
		}
		pSensitive := resp.ChoiceProb(k, "sensitive_privacy_drop")
		pSarcasm := resp.ChoiceProb(k, "sarcasm_or_joke")
		pNick := resp.ChoiceProb(k, "nickname_echo")
		pEphemeral := resp.ChoiceProb(k, "ephemeral_event")
		pEnduring := resp.ChoiceProb(k, "enduring_fact")

		switch {
		case pSensitive >= 0.45 || pSarcasm >= 0.55 || pNick >= 0.55:
			factsDropped++
		case choice == "ephemeral_event" && pEphemeral >= 0.55:
			factsRoutedEvent++
			ext.RecentEvents = append(ext.RecentEvents, struct {
				MemberID string `json:"member_id"`
				Event    string `json:"event"`
				Days     int    `json:"days,omitempty"`
			}{MemberID: cf.MemberID, Event: cf.Fact, Days: 14})
		default:
			if pEnduring >= 0.80 {
				cf.Serious = true
			}
			keptFacts = append(keptFacts, cf)
		}
	}
	ext.CandidateFacts = keptFacts

	if len(jokeKey) > 0 {
		keptJokes := ext.CandidateJokes[:0]
		for i, cj := range ext.CandidateJokes {
			if k, checked := jokeKey[i]; checked {
				if p, _, ok := resp.Noul(k); ok && p < 0.50 {
					jokesDropped++
					continue
				}
			}
			keptJokes = append(keptJokes, cj)
		}
		ext.CandidateJokes = keptJokes
	}

	if len(loreKey) > 0 {
		keptLore := ext.CandidateLore[:0]
		for i, cl := range ext.CandidateLore {
			if k, checked := loreKey[i]; checked {
				if p, _, ok := resp.Noul(k); ok && p < 0.60 {
					loreDropped++
					continue
				}
			}
			keptLore = append(keptLore, cl)
		}
		ext.CandidateLore = keptLore
	}

	if factsDropped > 0 || factsRoutedEvent > 0 || jokesDropped > 0 || loreDropped > 0 {
		s.log.Info("distill decision gate filtered candidates",
			"channel", ch, "model", resp.ModelUsed, "fallback_used", resp.FallbackUsed,
			"questions", len(qs),
			"facts_kept", len(ext.CandidateFacts), "facts_routed_event", factsRoutedEvent,
			"facts_dropped", factsDropped, "jokes_dropped", jokesDropped, "lore_dropped", loreDropped,
			"latency_ms", resp.LatencyMs)
	}
}
