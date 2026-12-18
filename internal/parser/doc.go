package parser

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/xuri/excelize/v2"

	"github.com/iMMIQ/fatfish/internal/util"
)

const (
	maxDocExtractUnzipBytes  = 24 << 20
	maxDocExtractXMLBytes    = 12 << 20
	maxDocExtractOutputBytes = 128 << 10
)

var supportedDocExts = map[string]string{
	".pdf":  "pdf",
	".xlsx": "xlsx",
	".docx": "docx",
	".txt":  "text",
	".md":   "text",
	".csv":  "text",
	".tsv":  "text",
	".json": "text",
	".yaml": "text",
	".yml":  "text",
	".log":  "text",
	".xml":  "text",
	".ini":  "text",
	".conf": "text",
	".go":   "text",
	".py":   "text",
	".js":   "text",
	".ts":   "text",
	".sql":  "text",
	".sh":   "text",
}

// IsSupportedDocFilename reports whether filename has a document or text extension
// supported by ExtractDocumentText.
func IsSupportedDocFilename(filename string) bool {
	ext := strings.ToLower(strings.TrimSpace(filepath.Ext(filename)))
	_, ok := supportedDocExts[ext]
	return ok
}

// ExtractDocumentText extracts readable plain text from uploaded group/DM files
// (.pdf, .xlsx, .docx, and UTF-8 text/code/log/csv/json/md files), bounded to maxRunes.
func ExtractDocumentText(ctx context.Context, filename, mimeType string, raw []byte, maxRunes int) (string, bool) {
	if len(raw) == 0 {
		return "", false
	}
	if maxRunes <= 0 {
		maxRunes = 2500
	}
	ext := strings.ToLower(strings.TrimSpace(filepath.Ext(filename)))
	kind := supportedDocExts[ext]
	if kind == "" {
		lowMime := strings.ToLower(strings.TrimSpace(mimeType))
		switch {
		case strings.Contains(lowMime, "pdf") || bytes.HasPrefix(raw, []byte("%PDF-")):
			kind = "pdf"
		case strings.Contains(lowMime, "spreadsheetml"):
			kind = "xlsx"
		case strings.Contains(lowMime, "wordprocessingml"):
			kind = "docx"
		case strings.HasPrefix(lowMime, "text/") || strings.Contains(lowMime, "json") || strings.Contains(lowMime, "xml"):
			kind = "text"
		default:
			return "", false
		}
	}

	var (
		text string
		err  error
	)
	switch kind {
	case "pdf":
		text, err = ExtractPDFPages(ctx, raw, 1, 12)
	case "xlsx":
		text, err = extractXLSXPlainText(raw)
	case "docx":
		text, err = extractDOCXPlainText(raw)
	case "text":
		if !utf8.Valid(raw) {
			return "", false
		}
		text = string(raw)
	default:
		return "", false
	}
	if err != nil {
		return "", false
	}
	text = strings.TrimSpace(text)
	if text == "" {
		return "", false
	}
	return util.ClipRunes(text, maxRunes), true
}

// ExtractXLSXText streams up to maxRowsPerSheet rows per sheet from an .xlsx archive without materializing the full worksheet in RAM.
func ExtractXLSXText(xlsxBytes []byte, maxRowsPerSheet, maxOutputBytes int) (string, error) {
	f, err := excelize.OpenReader(bytes.NewReader(xlsxBytes), excelize.Options{
		UnzipSizeLimit:    maxDocExtractUnzipBytes,
		UnzipXMLSizeLimit: maxDocExtractXMLBytes,
	})
	if err != nil {
		return "", err
	}
	defer f.Close()
	if maxRowsPerSheet <= 0 {
		maxRowsPerSheet = 80
	}
	if maxOutputBytes <= 0 {
		maxOutputBytes = maxDocExtractOutputBytes
	}
	var b strings.Builder
	for _, sheet := range f.GetSheetList() {
		if b.Len() >= maxOutputBytes {
			break
		}
		fmt.Fprintf(&b, "## Sheet: %s\n", sheet)
		rows, rerr := f.Rows(sheet)
		if rerr != nil {
			continue
		}
		rowIdx := 0
		for rows.Next() {
			if rowIdx >= maxRowsPerSheet || b.Len() >= maxOutputBytes {
				b.WriteString("...(truncated rows)\n")
				break
			}
			cols, cerr := rows.Columns()
			if cerr != nil {
				break
			}
			b.WriteString(strings.Join(cols, "\t"))
			b.WriteByte('\n')
			rowIdx++
		}
		_ = rows.Close()
	}
	return b.String(), nil
}

func extractXLSXPlainText(xlsxBytes []byte) (string, error) {
	return ExtractXLSXText(xlsxBytes, 80, maxDocExtractOutputBytes)
}

// ExtractDOCXText extracts bounded plain text from word/document.xml inside a .docx archive.
func ExtractDOCXText(docxBytes []byte, maxOutputBytes int) (string, error) {
	if maxOutputBytes <= 0 {
		maxOutputBytes = maxDocExtractOutputBytes
	}
	zr, err := zip.NewReader(bytes.NewReader(docxBytes), int64(len(docxBytes)))
	if err != nil {
		return "", err
	}
	idx := slices.IndexFunc(zr.File, func(f *zip.File) bool { return f.Name == "word/document.xml" })
	if idx < 0 {
		return "", errors.New("docx: word/document.xml not found")
	}
	f := zr.File[idx]
	if f.UncompressedSize64 > maxDocExtractXMLBytes {
		return "", fmt.Errorf("docx: word/document.xml exceeds %d MiB limit", maxDocExtractXMLBytes>>20)
	}
	rc, err := f.Open()
	if err != nil {
		return "", err
	}
	defer rc.Close()
	dec := xml.NewDecoder(io.LimitReader(rc, maxDocExtractXMLBytes))
	var out strings.Builder
	for tok, err := dec.Token(); err == nil; tok, err = dec.Token() {
		switch x := tok.(type) {
		case xml.CharData:
			out.Write(x)
		case xml.EndElement:
			if x.Name.Local == "p" {
				out.WriteByte('\n')
			}
		}
		if out.Len() >= maxOutputBytes {
			out.WriteString("\n...(truncated)")
			break
		}
	}
	return strings.TrimSpace(out.String()), nil
}

func extractDOCXPlainText(docxBytes []byte) (string, error) {
	return ExtractDOCXText(docxBytes, maxDocExtractOutputBytes)
}
