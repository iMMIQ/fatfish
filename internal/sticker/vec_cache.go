package sticker

import (
	"bufio"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/vec"
)

const (
	stickerVecCacheFile  = "sticker_vec_index.bin"
	stickerVecCacheMagic = "FFSV0001"
	vecCacheBufBytes     = 256 << 10
)

func (e *Engine) vecCachePath() string {
	if e == nil || e.store == nil {
		return ""
	}
	dir := e.store.DataDir()
	if dir == "" {
		return ""
	}
	return filepath.Join(dir, stickerVecCacheFile)
}

func loadStickerVecCache(path string, dim int, wantCnt int, wantMaxCreated, wantSumRowID, wantRev int64, alpha float32) (map[string]model.Sticker, [2]*vec.FlatF16Index, bool) {
	if path == "" || dim <= 0 || wantCnt <= 0 {
		return nil, [2]*vec.FlatF16Index{}, false
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, [2]*vec.FlatF16Index{}, false
	}
	defer f.Close()

	br := bufio.NewReaderSize(f, vecCacheBufBytes)
	hasher := sha256.New()
	tr := io.TeeReader(br, hasher)

	var hdr [40]byte
	if _, err := io.ReadFull(tr, hdr[:]); err != nil {
		return nil, [2]*vec.FlatF16Index{}, false
	}
	if string(hdr[0:8]) != stickerVecCacheMagic {
		return nil, [2]*vec.FlatF16Index{}, false
	}
	fileDim := int(binary.LittleEndian.Uint32(hdr[8:12]))
	fileCnt := int(binary.LittleEndian.Uint32(hdr[12:16]))
	fileMaxCreated := int64(binary.LittleEndian.Uint64(hdr[16:24]))
	fileSumRowID := int64(binary.LittleEndian.Uint64(hdr[24:32]))
	fileRev := int64(binary.LittleEndian.Uint64(hdr[32:40]))
	if fileDim != dim || fileCnt != wantCnt || fileMaxCreated != wantMaxCreated || fileSumRowID != wantSumRowID || fileRev != wantRev {
		return nil, [2]*vec.FlatF16Index{}, false
	}

	var idxs [2]*vec.FlatF16Index
	for i := range 2 {
		idxs[i] = vec.NewFlatF16Index(dim, alpha)
		idxs[i].Reserve(fileCnt)
	}
	stMap := make(map[string]model.Sticker, fileCnt)
	vecBytes := dim * 2
	vecBuf := make([]byte, vecBytes)
	var strBuf []byte

	readStr := func() (string, error) {
		var lbuf [4]byte
		if _, err := io.ReadFull(tr, lbuf[:]); err != nil {
			return "", err
		}
		n := int(binary.LittleEndian.Uint32(lbuf[:]))
		if n == 0 {
			return "", nil
		}
		if n > 1<<20 {
			return "", errors.New("sticker cache string too large")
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

	for range fileCnt {
		var st model.Sticker
		var err error
		if st.StickerID, err = readStr(); err != nil {
			return nil, [2]*vec.FlatF16Index{}, false
		}
		if st.PackID, err = readStr(); err != nil {
			return nil, [2]*vec.FlatF16Index{}, false
		}
		if st.SHA256, err = readStr(); err != nil {
			return nil, [2]*vec.FlatF16Index{}, false
		}
		if st.RelPath, err = readStr(); err != nil {
			return nil, [2]*vec.FlatF16Index{}, false
		}
		if st.Status, err = readStr(); err != nil {
			return nil, [2]*vec.FlatF16Index{}, false
		}
		if st.OCRText, err = readStr(); err != nil {
			return nil, [2]*vec.FlatF16Index{}, false
		}
		if st.IntentText, err = readStr(); err != nil {
			return nil, [2]*vec.FlatF16Index{}, false
		}
		if st.ContentText, err = readStr(); err != nil {
			return nil, [2]*vec.FlatF16Index{}, false
		}
		var meta [10]byte // createdMs(8) + flags(2)
		if _, err := io.ReadFull(tr, meta[:]); err != nil {
			return nil, [2]*vec.FlatF16Index{}, false
		}
		if createdMs := int64(binary.LittleEndian.Uint64(meta[0:8])); createdMs > 0 {
			st.CreatedAt = time.UnixMilli(createdMs)
		}
		flags := binary.LittleEndian.Uint16(meta[8:10])
		if flags&1 != 0 {
			if _, err := io.ReadFull(tr, vecBuf); err != nil {
				return nil, [2]*vec.FlatF16Index{}, false
			}
			idxs[0].UpsertPreencoded(st.StickerID, vecBuf)
		}
		if flags&2 != 0 {
			if _, err := io.ReadFull(tr, vecBuf); err != nil {
				return nil, [2]*vec.FlatF16Index{}, false
			}
			idxs[1].UpsertPreencoded(st.StickerID, vecBuf)
		}
		stMap[st.StickerID] = st
	}

	var wantSum [32]byte
	if _, err := io.ReadFull(br, wantSum[:]); err != nil {
		return nil, [2]*vec.FlatF16Index{}, false
	}
	var gotSum [32]byte
	copy(gotSum[:], hasher.Sum(nil))
	if gotSum != wantSum {
		return nil, [2]*vec.FlatF16Index{}, false
	}
	return stMap, idxs, true
}

func saveStickerVecCache(path string, dim int, maxCreated, sumRowID, rev int64, stMap map[string]model.Sticker, idxs [2]*vec.FlatF16Index) error {
	if path == "" || dim <= 0 || len(stMap) == 0 {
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

	bw := bufio.NewWriterSize(f, vecCacheBufBytes)
	hasher := sha256.New()
	mw := io.MultiWriter(bw, hasher)

	var hdr [40]byte
	copy(hdr[0:8], stickerVecCacheMagic)
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(dim))
	binary.LittleEndian.PutUint32(hdr[12:16], uint32(len(stMap)))
	binary.LittleEndian.PutUint64(hdr[16:24], uint64(maxCreated))
	binary.LittleEndian.PutUint64(hdr[24:32], uint64(sumRowID))
	binary.LittleEndian.PutUint64(hdr[32:40], uint64(rev))
	if _, err := mw.Write(hdr[:]); err != nil {
		return err
	}

	writeStr := func(s string) error {
		var lbuf [4]byte
		binary.LittleEndian.PutUint32(lbuf[:], uint32(len(s)))
		if _, err := mw.Write(lbuf[:]); err != nil {
			return err
		}
		if len(s) == 0 {
			return nil
		}
		_, err := io.WriteString(mw, s)
		return err
	}

	vecBuf0 := make([]byte, dim*2)
	vecBuf1 := make([]byte, dim*2)
	for _, st := range stMap {
		for _, s := range [...]string{st.StickerID, st.PackID, st.SHA256, st.RelPath, st.Status, st.OCRText, st.IntentText, st.ContentText} {
			if err := writeStr(s); err != nil {
				return err
			}
		}
		has0 := idxs[0].EncodeIDInto(st.StickerID, vecBuf0)
		has1 := idxs[1].EncodeIDInto(st.StickerID, vecBuf1)
		var flags uint16
		if has0 {
			flags |= 1
		}
		if has1 {
			flags |= 2
		}
		var meta [10]byte
		if !st.CreatedAt.IsZero() {
			binary.LittleEndian.PutUint64(meta[0:8], uint64(st.CreatedAt.UnixMilli()))
		}
		binary.LittleEndian.PutUint16(meta[8:10], flags)
		if _, err := mw.Write(meta[:]); err != nil {
			return err
		}
		if has0 {
			if _, err := mw.Write(vecBuf0); err != nil {
				return err
			}
		}
		if has1 {
			if _, err := mw.Write(vecBuf1); err != nil {
				return err
			}
		}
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
