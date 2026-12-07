package ingest

import (
	"bufio"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/store"
)

// MessageLine matches docs/INGEST_FORMAT.md Section 1.
type MessageLine struct {
	ChannelID     string       `json:"channel_id"`
	PlatformMsgID string       `json:"platform_msg_id,omitempty"`
	SenderID      string       `json:"sender_id"`
	SenderName    string       `json:"sender_name"`
	FromBot       bool         `json:"from_bot,omitempty"`
	CreatedAtMs   int64        `json:"created_at_ms"`
	Parts         []model.Part `json:"parts"`
}

// StickerManifestLine matches docs/INGEST_FORMAT.md Section 2.
type StickerManifestLine struct {
	File        string `json:"file"`
	OCRText     string `json:"ocr_text,omitempty"`
	IntentText  string `json:"intent_text,omitempty"`
	ContentText string `json:"content_text,omitempty"`
	Caption     string `json:"caption,omitempty"` // Legacy single-field fallback
	Status      string `json:"status,omitempty"`
}

type Report struct {
	Total    int
	Inserted int
	Skipped  int
}

func readJSONL[T any](path string, strict bool, maxBuf int) ([]T, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, min(maxBuf, 1<<20)), maxBuf)
	var out []T
	for lineNo := 1; sc.Scan(); lineNo++ {
		raw := strings.TrimSpace(sc.Text())
		if raw == "" {
			continue
		}
		var item T
		if err := json.Unmarshal([]byte(raw), &item); err != nil {
			if strict {
				return nil, fmt.Errorf("ingest: line %d invalid JSON: %w", lineNo, err)
			}
			continue
		}
		out = append(out, item)
	}
	return out, sc.Err()
}

// MessagesJSONL imports generic normalized messages from a .jsonl file in chronological order,
// deduplicating idempotently via (channel_id, created_at_ms, sender_id, sha256(plain_text)).
func MessagesJSONL(ctx context.Context, st *store.Store, path string) (Report, error) {
	rawLines, err := readJSONL[MessageLine](path, true, 16<<20)
	if err != nil {
		return Report{}, err
	}
	lines := make([]MessageLine, 0, len(rawLines))
	for _, it := range rawLines {
		if it.ChannelID != "" && it.SenderID != "" && len(it.Parts) > 0 {
			lines = append(lines, it)
		}
	}
	slices.SortStableFunc(lines, func(a, b MessageLine) int {
		if c := cmp.Compare(a.ChannelID, b.ChannelID); c != 0 {
			return c
		}
		return cmp.Compare(a.CreatedAtMs, b.CreatedAtMs)
	})
	msgs := make([]*model.Message, len(lines))
	for i, it := range lines {
		msgs[i] = &model.Message{
			ChannelID:     model.ChannelID(it.ChannelID),
			PlatformMsgID: it.PlatformMsgID,
			SenderID:      it.SenderID,
			SenderName:    it.SenderName,
			FromBot:       it.FromBot,
			Parts:         it.Parts,
			CreatedAt:     time.UnixMilli(it.CreatedAtMs),
		}
	}
	ins, skp, err := st.IngestMessagesBatch(ctx, msgs)
	return Report{Total: len(lines), Inserted: ins, Skipped: skp}, err
}

// StickerDir imports a generic sticker pack directory with optional manifest.jsonl.
// Copies images into destPackDir/<packID>/ (if different) and deduplicates by SHA-256.
func StickerDir(ctx context.Context, st *store.Store, srcDir, destPackDir, packID string) (Report, error) {
	packID = cmp.Or(packID, "default")
	manifest := make(map[string]StickerManifestLine)
	if items, err := readJSONL[StickerManifestLine](filepath.Join(srcDir, "manifest.jsonl"), false, 8<<20); err == nil {
		for _, ml := range items {
			if ml.File != "" {
				manifest[filepath.Clean(ml.File)] = ml
			}
		}
	}

	var files []string
	err := filepath.WalkDir(srcDir, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		switch strings.ToLower(filepath.Ext(d.Name())) {
		case ".png", ".jpg", ".jpeg", ".gif", ".webp":
			files = append(files, path)
		}
		return nil
	})
	if err != nil {
		return Report{}, err
	}
	slices.Sort(files)

	targetDir := filepath.Join(destPackDir, packID)
	if err := os.MkdirAll(targetDir, 0o755); err != nil {
		return Report{}, err
	}

	rep := Report{Total: len(files)}
	for _, fullPath := range files {
		raw, err := os.ReadFile(fullPath)
		if err != nil {
			rep.Skipped++
			continue
		}
		sum := sha256.Sum256(raw)
		hash := hex.EncodeToString(sum[:])
		dstName := hash[:16] + strings.ToLower(filepath.Ext(fullPath))
		dstFull := filepath.Join(targetDir, dstName)
		if _, err := os.Stat(dstFull); os.IsNotExist(err) {
			if err := os.WriteFile(dstFull, raw, 0o644); err != nil {
				return rep, err
			}
		}
		relSrc, _ := filepath.Rel(srcDir, fullPath)
		ml, ok := manifest[filepath.Clean(relSrc)]
		if !ok {
			ml = manifest[filepath.Base(fullPath)]
		}
		contentText := cmp.Or(strings.TrimSpace(ml.ContentText), strings.TrimSpace(ml.Caption))
		status := strings.TrimSpace(ml.Status)
		if status == "" {
			if contentText != "" || ml.IntentText != "" || ml.OCRText != "" {
				status = "ready"
			} else {
				status = "needs_review"
			}
		}
		stk := model.Sticker{
			StickerID:   "stk_" + hash[:12],
			PackID:      packID,
			SHA256:      hash,
			RelPath:     filepath.Join(packID, dstName),
			Status:      status,
			OCRText:     strings.TrimSpace(ml.OCRText),
			IntentText:  strings.TrimSpace(ml.IntentText),
			ContentText: contentText,
			CreatedAt:   time.Now(),
		}
		if err := st.UpsertSticker(ctx, stk, nil, nil); err != nil {
			return rep, err
		}
		rep.Inserted++
	}
	return rep, nil
}
