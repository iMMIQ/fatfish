package tool

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/iMMIQ/fatfish/internal/infer"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/store"
)

// GenerateImageArgs defines flat, $ref-free parameters for AI image generation and image-to-image editing.
type GenerateImageArgs struct {
	Prompt      string   `json:"prompt" jsonschema:"required,description=Visual prompt or edit instruction (ZH or EN)"`
	MediaIDs    []string `json:"media_ids,omitempty" jsonschema:"description=Optional 1-2 channel media_id values (e.g. ['m_0042']) to edit/reference"`
	AspectRatio string   `json:"aspect_ratio,omitempty" jsonschema:"enum=1:1,enum=16:9,enum=9:16,enum=4:3,enum=3:4,description=Output aspect ratio (default auto)"`
}

// ImageGenTool generates new images or edits existing channel images via Gemini native image models,
// returning DirectMedia for immediate channel delivery with per-user and per-channel cooldown guards.
type ImageGenTool struct {
	hub               *infer.Hub
	store             *store.Store
	mu                sync.Mutex
	userCooldown      time.Duration
	chanCooldown      time.Duration
	proactiveCooldown time.Duration
	lastUser          map[string]time.Time
	lastChan          map[model.ChannelID]time.Time
	lastProactiveChan map[model.ChannelID]time.Time
}

func NewImageGenTool(hub *infer.Hub, st *store.Store, userCooldownSec, chanCooldownSec int) *ImageGenTool {
	t := &ImageGenTool{
		hub:               hub,
		store:             st,
		proactiveCooldown: 4 * time.Hour,
		lastUser:          make(map[string]time.Time),
		lastChan:          make(map[model.ChannelID]time.Time),
		lastProactiveChan: make(map[model.ChannelID]time.Time),
	}
	t.UpdateCooldowns(userCooldownSec, chanCooldownSec)
	return t
}

func (t *ImageGenTool) UpdateCooldowns(userCooldownSec, chanCooldownSec int) {
	t.mu.Lock()
	t.userCooldown = time.Duration(max(userCooldownSec, 0)) * time.Second
	t.chanCooldown = time.Duration(max(chanCooldownSec, 0)) * time.Second
	t.mu.Unlock()
}

func (t *ImageGenTool) Name() string           { return "generate_image" }
func (t *ImageGenTool) ReadOnly() bool         { return false }
func (t *ImageGenTool) Timeout() time.Duration { return 60 * time.Second }
func (t *ImageGenTool) Description() string {
	return "Generate or edit an AI image (via media_id) and deliver it directly. Primary use: explicit requests to draw/edit images; rare secondary use: high-comedy meme edits/roast counter-attacks on funny group images (guarded by a strict 4h proactive cooldown). Use compute for charts/tables/diagrams."
}

func isExplicitImageTurn(kind string) bool {
	return kind == "" || kind == "mention" || kind == "reply" || kind == "dm"
}

func (t *ImageGenTool) checkAndReserveCooldown(tc ToolContext, now time.Time) error {
	explicit := isExplicitImageTurn(tc.TriggerKind)
	t.mu.Lock()
	defer t.mu.Unlock()
	if !explicit && t.proactiveCooldown > 0 {
		if last, ok := t.lastProactiveChan[tc.ChannelID]; ok {
			if rem := t.proactiveCooldown - now.Sub(last); rem > 0 {
				return fmt.Errorf("generate_image: 主动二创梗图冷却中（请直接文字/表情包回复，不必生图）")
			}
		}
		t.lastProactiveChan[tc.ChannelID] = now
	}
	if tc.IsAdmin && explicit {
		return nil
	}
	if t.chanCooldown > 0 {
		if last, ok := t.lastChan[tc.ChannelID]; ok {
			if rem := t.chanCooldown - now.Sub(last); rem > 0 {
				return fmt.Errorf("generate_image: 频道生图冷却中，请约 %d 秒后再试", max(int(rem.Seconds()+0.9), 1))
			}
		}
	}
	userKey := string(tc.ChannelID) + "|" + tc.SenderID
	if t.userCooldown > 0 && tc.SenderID != "" {
		if last, ok := t.lastUser[userKey]; ok {
			if rem := t.userCooldown - now.Sub(last); rem > 0 {
				return fmt.Errorf("generate_image: 你的生图冷却中，请约 %d 秒后再试", max(int(rem.Seconds()+0.9), 1))
			}
		}
	}
	t.lastChan[tc.ChannelID] = now
	if tc.SenderID != "" {
		t.lastUser[userKey] = now
	}
	// Prune stale entries lazily to bound memory.
	if len(t.lastUser) > 512 {
		cutoff := now.Add(-max(t.userCooldown, 5*time.Minute))
		for k, ts := range t.lastUser {
			if ts.Before(cutoff) {
				delete(t.lastUser, k)
			}
		}
	}
	return nil
}

func (t *ImageGenTool) releaseCooldown(tc ToolContext, stamp time.Time) {
	t.mu.Lock()
	if t.lastChan[tc.ChannelID].Equal(stamp) {
		delete(t.lastChan, tc.ChannelID)
	}
	if t.lastProactiveChan[tc.ChannelID].Equal(stamp) {
		delete(t.lastProactiveChan, tc.ChannelID)
	}
	userKey := string(tc.ChannelID) + "|" + tc.SenderID
	if t.lastUser[userKey].Equal(stamp) {
		delete(t.lastUser, userKey)
	}
	t.mu.Unlock()
}

func (t *ImageGenTool) Execute(ctx context.Context, tc ToolContext, args GenerateImageArgs) (ToolResult, error) {
	prompt := strings.TrimSpace(args.Prompt)
	if prompt == "" {
		return ToolResult{}, errors.New("generate_image: prompt is required")
	}
	if t.hub == nil || !t.hub.HasImageGen() {
		return ToolResult{}, errors.New("generate_image: image generation model is not configured")
	}
	now := time.Now()
	if err := t.checkAndReserveCooldown(tc, now); err != nil {
		return ToolResult{}, err
	}

	var inputs []infer.ImageInput
	if len(args.MediaIDs) > 0 {
		if t.store == nil {
			t.releaseCooldown(tc, now)
			return ToolResult{}, errors.New("generate_image: media store unavailable for image editing")
		}
		for i, rawID := range args.MediaIDs {
			if i >= 2 {
				break
			}
			mid := strings.TrimSpace(rawID)
			if mid == "" {
				continue
			}
			asset, err := t.store.GetMediaAsset(ctx, tc.ChannelID, mid)
			if err != nil || asset.SHA256 == "" {
				t.releaseCooldown(tc, now)
				return ToolResult{}, fmt.Errorf("generate_image: media_id %q not found in current channel", mid)
			}
			raw, mimeType, err := t.store.Blobs().ReadMediaBytes(asset.SHA256, asset.MimeType)
			if err != nil || len(raw) == 0 {
				t.releaseCooldown(tc, now)
				return ToolResult{}, fmt.Errorf("generate_image: failed to load media_id %q: %w", mid, err)
			}
			inputs = append(inputs, infer.ImageInput{MimeType: mimeType, Data: raw})
		}
	}

	res, err := t.hub.GenerateImage(ctx, prompt, inputs, args.AspectRatio)
	if err != nil {
		t.releaseCooldown(tc, now)
		return ToolResult{}, err
	}
	ext := ".png"
	if strings.Contains(strings.ToLower(res.MimeType), "jpeg") || strings.Contains(strings.ToLower(res.MimeType), "jpg") {
		ext = ".jpg"
	} else if strings.Contains(strings.ToLower(res.MimeType), "webp") {
		ext = ".webp"
	}
	filename := "generated" + ext
	caption := cmp.Or(res.Caption, "AI generated image")
	modeLabel := "text-to-image"
	if len(inputs) > 0 {
		modeLabel = fmt.Sprintf("image-edit(%d refs)", len(inputs))
	}
	return ToolResult{
		TextForLLM: fmt.Sprintf("Generated image (%s, %s, %d KB, %dms). Keep your text reply short and natural; the image is queued for direct delivery.",
			modeLabel, res.ModelUsed, len(res.Data)/1024, res.LatencyMs),
		DirectMedia: []model.DirectMedia{{
			MimeType: res.MimeType,
			Data:     res.Data,
			Filename: filename,
			Caption:  caption,
		}},
		SideEffect: fmt.Sprintf("generate_image(%s, model=%s, bytes=%d)", modeLabel, res.ModelUsed, len(res.Data)),
	}, nil
}
