package memory

import (
	"bufio"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/vec"
)

const (
	episodeVecCacheFile     = "episode_vec_index.bin"
	episodeVecCacheMagic    = "FFEV0001"
	episodeVecCacheBufBytes = 256 << 10
	episodeVecCacheMaxDelta = 500
)

func (s *Service) vecCachePath() string {
	if s == nil || s.store == nil {
		return ""
	}
	dir := s.store.DataDir()
	if dir == "" {
		return ""
	}
	return filepath.Join(dir, episodeVecCacheFile)
}

type episodeVecCacheResult struct {
	epIndices map[model.ChannelID]*vec.FlatF16Index
	epMeta    map[int64]episodeMeta
	dgIndices map[model.ChannelID]*vec.FlatF16Index
	epLoaded  int
	epMaxID   int64
	dgLoaded  int
	exact     bool
}

func loadEpisodeVecCache(path string, dim int, wantRev int64, wantEpCnt int, wantEpMaxID int64, wantDgCnt int, wantDgMaxTS int64) (*episodeVecCacheResult, bool) {
	if path == "" || dim <= 0 || wantEpCnt <= 0 {
		return nil, false
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, false
	}
	defer f.Close()

	br := bufio.NewReaderSize(f, episodeVecCacheBufBytes)
	hasher := sha256.New()
	tr := io.TeeReader(br, hasher)

	var hdr [44]byte
	if _, err := io.ReadFull(tr, hdr[:]); err != nil {
		return nil, false
	}
	if string(hdr[0:8]) != episodeVecCacheMagic {
		return nil, false
	}
	fileDim := int(binary.LittleEndian.Uint32(hdr[8:12]))
	fileRev := int64(binary.LittleEndian.Uint64(hdr[12:20]))
	fileEpCnt := int(binary.LittleEndian.Uint32(hdr[20:24]))
	fileEpMaxID := int64(binary.LittleEndian.Uint64(hdr[24:32]))
	fileDgCnt := int(binary.LittleEndian.Uint32(hdr[32:36]))
	fileDgMaxTS := int64(binary.LittleEndian.Uint64(hdr[36:44]))
	if fileDim != dim || fileRev != wantRev || fileDgCnt != wantDgCnt || fileDgMaxTS != wantDgMaxTS {
		return nil, false
	}
	exact := fileEpCnt == wantEpCnt && fileEpMaxID == wantEpMaxID
	delta := !exact && fileEpCnt > 0 && fileEpCnt < wantEpCnt && fileEpMaxID > 0 && fileEpMaxID < wantEpMaxID && (wantEpCnt-fileEpCnt) <= episodeVecCacheMaxDelta
	if !exact && !delta {
		return nil, false
	}

	var strBuf []byte
	readStr16 := func() (string, error) {
		var lbuf [2]byte
		if _, err := io.ReadFull(tr, lbuf[:]); err != nil {
			return "", err
		}
		n := int(binary.LittleEndian.Uint16(lbuf[:]))
		if n == 0 {
			return "", nil
		}
		if cap(strBuf) < n {
			strBuf = make([]byte, n)
		}
		b := strBuf[:n]
		if _, err := io.ReadFull(tr, b); err != nil {
			return "", err
		}
		return string(b), nil
	}

	var chHdr [4]byte
	if _, err := io.ReadFull(tr, chHdr[:]); err != nil {
		return nil, false
	}
	nCh := int(binary.LittleEndian.Uint32(chHdr[:]))
	if nCh > 1<<20 {
		return nil, false
	}
	channels := make([]model.ChannelID, nCh)
	epCounts := make([]int, nCh)
	dgCounts := make([]int, nCh)
	for i := range nCh {
		cs, err := readStr16()
		if err != nil {
			return nil, false
		}
		channels[i] = model.ChannelID(cs)
		var cnts [8]byte
		if _, err := io.ReadFull(tr, cnts[:]); err != nil {
			return nil, false
		}
		epCounts[i] = int(binary.LittleEndian.Uint32(cnts[0:4]))
		dgCounts[i] = int(binary.LittleEndian.Uint32(cnts[4:8]))
	}

	newIndices := make(map[model.ChannelID]*vec.FlatF16Index, nCh)
	newDgIndices := make(map[model.ChannelID]*vec.FlatF16Index, nCh)
	for i, ch := range channels {
		if epCounts[i] > 0 {
			idx := vec.NewFlatF16Index(dim, 0)
			idx.Reserve(epCounts[i])
			newIndices[ch] = idx
		}
		if dgCounts[i] > 0 {
			idx := vec.NewFlatF16Index(dim, 0)
			idx.Reserve(dgCounts[i])
			newDgIndices[ch] = idx
		}
	}

	newMeta := make(map[int64]episodeMeta, wantEpCnt)
	internPool := make(map[string]string, 256)
	intern := func(v string) string {
		if existing, ok := internPool[v]; ok {
			return existing
		}
		internPool[v] = v
		return v
	}

	vecBuf := make([]byte, dim*2)
	loaded := 0
	var maxID int64
	for range fileEpCnt {
		var recHdr [30]byte // id(8) + chIdx(4) + startMs(8) + endMs(8) + nPart(2)
		if _, err := io.ReadFull(tr, recHdr[:]); err != nil {
			return nil, false
		}
		id := int64(binary.LittleEndian.Uint64(recHdr[0:8]))
		chIdx := int(binary.LittleEndian.Uint32(recHdr[8:12]))
		startMs := int64(binary.LittleEndian.Uint64(recHdr[12:20]))
		endMs := int64(binary.LittleEndian.Uint64(recHdr[20:28]))
		nPart := int(binary.LittleEndian.Uint16(recHdr[28:30]))
		if chIdx < 0 || chIdx >= nCh {
			return nil, false
		}
		var pids []string
		if nPart > 0 {
			pids = make([]string, nPart)
			for i := range nPart {
				ps, err := readStr16()
				if err != nil {
					return nil, false
				}
				pids[i] = intern(ps)
			}
		}
		if _, err := io.ReadFull(tr, vecBuf); err != nil {
			return nil, false
		}
		ch := channels[chIdx]
		if !getOrNewIndex(newIndices, ch, dim).UpsertPreencoded(episodeKey(id), vecBuf) {
			return nil, false
		}
		newMeta[id] = episodeMeta{
			channelID:    ch,
			startTS:      startMs,
			endTS:        endMs,
			participants: pids,
		}
		loaded++
		maxID = max(maxID, id)
	}

	dgLoaded := 0
	for range fileDgCnt {
		var chBuf [4]byte
		if _, err := io.ReadFull(tr, chBuf[:]); err != nil {
			return nil, false
		}
		chIdx := int(binary.LittleEndian.Uint32(chBuf[:]))
		if chIdx < 0 || chIdx >= nCh {
			return nil, false
		}
		dayKey, err := readStr16()
		if err != nil {
			return nil, false
		}
		if _, err := io.ReadFull(tr, vecBuf); err != nil {
			return nil, false
		}
		if !getOrNewIndex(newDgIndices, channels[chIdx], dim).UpsertPreencoded(dayKey, vecBuf) {
			return nil, false
		}
		dgLoaded++
	}

	var wantSum [32]byte
	if _, err := io.ReadFull(br, wantSum[:]); err != nil {
		return nil, false
	}
	var gotSum [32]byte
	copy(gotSum[:], hasher.Sum(nil))
	if gotSum != wantSum || loaded != fileEpCnt || dgLoaded != fileDgCnt {
		return nil, false
	}
	return &episodeVecCacheResult{
		epIndices: newIndices,
		epMeta:    newMeta,
		dgIndices: newDgIndices,
		epLoaded:  loaded,
		epMaxID:   maxID,
		dgLoaded:  dgLoaded,
		exact:     exact,
	}, true
}

func saveEpisodeVecCache(
	path string, dim int, rev int64,
	epCount int, epMaxID int64, dgCount int, dgMaxTS int64,
	epIndices map[model.ChannelID]*vec.FlatF16Index,
	epMeta map[int64]episodeMeta,
	dgIndices map[model.ChannelID]*vec.FlatF16Index,
) error {
	if path == "" || dim <= 0 || epCount <= 0 {
		return nil
	}
	tmpPath := fmt.Sprintf("%s.tmp.%d.%d", path, os.Getpid(), time.Now().UnixNano())
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = f.Close()
			_ = os.Remove(tmpPath)
		}
	}()

	bw := bufio.NewWriterSize(f, episodeVecCacheBufBytes)
	hasher := sha256.New()
	mw := io.MultiWriter(bw, hasher)

	var hdr [44]byte
	copy(hdr[0:8], episodeVecCacheMagic)
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(dim))
	binary.LittleEndian.PutUint64(hdr[12:20], uint64(rev))
	binary.LittleEndian.PutUint32(hdr[20:24], uint32(epCount))
	binary.LittleEndian.PutUint64(hdr[24:32], uint64(epMaxID))
	binary.LittleEndian.PutUint32(hdr[32:36], uint32(dgCount))
	binary.LittleEndian.PutUint64(hdr[36:44], uint64(dgMaxTS))
	if _, err := mw.Write(hdr[:]); err != nil {
		return err
	}

	writeStr16 := func(s string) error {
		if len(s) > 0xffff {
			return errors.New("episode cache string exceeds uint16")
		}
		var lbuf [2]byte
		binary.LittleEndian.PutUint16(lbuf[:], uint16(len(s)))
		if _, err := mw.Write(lbuf[:]); err != nil {
			return err
		}
		if len(s) == 0 {
			return nil
		}
		_, err := io.WriteString(mw, s)
		return err
	}

	chSet := make(map[model.ChannelID]struct{}, len(epIndices)+len(dgIndices))
	for ch := range epIndices {
		chSet[ch] = struct{}{}
	}
	for ch := range dgIndices {
		chSet[ch] = struct{}{}
	}
	channels := make([]model.ChannelID, 0, len(chSet))
	for ch := range chSet {
		channels = append(channels, ch)
	}
	slices.Sort(channels)
	chToIdx := make(map[model.ChannelID]uint32, len(channels))
	for i, ch := range channels {
		chToIdx[ch] = uint32(i)
	}

	var chHdr [4]byte
	binary.LittleEndian.PutUint32(chHdr[:], uint32(len(channels)))
	if _, err := mw.Write(chHdr[:]); err != nil {
		return err
	}
	for _, ch := range channels {
		if err := writeStr16(string(ch)); err != nil {
			return err
		}
		var cnts [8]byte
		if idx := epIndices[ch]; idx != nil {
			binary.LittleEndian.PutUint32(cnts[0:4], uint32(idx.Len()))
		}
		if idx := dgIndices[ch]; idx != nil {
			binary.LittleEndian.PutUint32(cnts[4:8], uint32(idx.Len()))
		}
		if _, err := mw.Write(cnts[:]); err != nil {
			return err
		}
	}

	epIDs := make([]int64, 0, len(epMeta))
	for id := range epMeta {
		epIDs = append(epIDs, id)
	}
	slices.Sort(epIDs)

	vecBuf := make([]byte, dim*2)
	writtenEp := 0
	for _, id := range epIDs {
		m := epMeta[id]
		idx := epIndices[m.channelID]
		if idx == nil || !idx.EncodeIDInto(episodeKey(id), vecBuf) {
			return fmt.Errorf("episode cache missing vector for id=%d", id)
		}
		var recHdr [30]byte
		binary.LittleEndian.PutUint64(recHdr[0:8], uint64(id))
		binary.LittleEndian.PutUint32(recHdr[8:12], chToIdx[m.channelID])
		binary.LittleEndian.PutUint64(recHdr[12:20], uint64(m.startTS))
		binary.LittleEndian.PutUint64(recHdr[20:28], uint64(m.endTS))
		binary.LittleEndian.PutUint16(recHdr[28:30], uint16(len(m.participants)))
		if _, err := mw.Write(recHdr[:]); err != nil {
			return err
		}
		for _, pid := range m.participants {
			if err := writeStr16(pid); err != nil {
				return err
			}
		}
		if _, err := mw.Write(vecBuf); err != nil {
			return err
		}
		writtenEp++
	}
	if writtenEp != epCount {
		return fmt.Errorf("episode cache count mismatch: wrote=%d want=%d", writtenEp, epCount)
	}

	writtenDg := 0
	var dgWriteErr error
	for _, ch := range channels {
		idx := dgIndices[ch]
		if idx == nil {
			continue
		}
		chIdx := chToIdx[ch]
		idx.ForEachEncoded(func(dayKey string, raw []byte) bool {
			var chBuf [4]byte
			binary.LittleEndian.PutUint32(chBuf[:], chIdx)
			if _, err := mw.Write(chBuf[:]); err != nil {
				dgWriteErr = err
				return false
			}
			if err := writeStr16(dayKey); err != nil {
				dgWriteErr = err
				return false
			}
			if _, err := mw.Write(raw); err != nil {
				dgWriteErr = err
				return false
			}
			writtenDg++
			return true
		})
		if dgWriteErr != nil {
			return dgWriteErr
		}
	}
	if writtenDg != dgCount {
		return fmt.Errorf("digest cache count mismatch: wrote=%d want=%d", writtenDg, dgCount)
	}

	if _, err := bw.Write(hasher.Sum(nil)); err != nil {
		return err
	}
	if err := bw.Flush(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	cleanup = false
	if err := os.Rename(tmpPath, path); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return nil
}
