package parser

import (
	"archive/zip"
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/xuri/excelize/v2"
)

func TestExtractDocumentTextFormats(t *testing.T) {
	if !IsSupportedDocFilename("report.PDF") || !IsSupportedDocFilename("data.xlsx") || !IsSupportedDocFilename("notes.docx") || !IsSupportedDocFilename("app.log") {
		t.Fatal("expected pdf/xlsx/docx/log to be supported")
	}
	if IsSupportedDocFilename("archive.zip") || IsSupportedDocFilename("photo.png") {
		t.Fatal("expected zip/png not to be treated as supported docs")
	}

	// 1. Plain UTF-8 text / CSV
	ctx := context.Background()
	txt, ok := ExtractDocumentText(ctx, "budget.csv", "text/csv", []byte("项目,金额\n机票,3200\n酒店,2400"), 1000)
	if !ok || !strings.Contains(txt, "机票,3200") {
		t.Fatalf("expected csv extraction, got ok=%v txt=%q", ok, txt)
	}

	// 2. XLSX workbook
	wb := excelize.NewFile()
	_ = wb.SetCellValue("Sheet1", "A1", "标的")
	_ = wb.SetCellValue("Sheet1", "B1", "目标价")
	_ = wb.SetCellValue("Sheet1", "A2", "NVDA")
	_ = wb.SetCellValue("Sheet1", "B2", "180")
	var xlsxBuf bytes.Buffer
	if err := wb.Write(&xlsxBuf); err != nil {
		t.Fatalf("write xlsx: %v", err)
	}
	xlsxTxt, ok := ExtractDocumentText(ctx, "watchlist.xlsx", "", xlsxBuf.Bytes(), 1000)
	if !ok || !strings.Contains(xlsxTxt, "NVDA\t180") {
		t.Fatalf("expected xlsx extraction, got ok=%v txt=%q", ok, xlsxTxt)
	}

	// 3. DOCX archive
	var docxBuf bytes.Buffer
	zw := zip.NewWriter(&docxBuf)
	fw, _ := zw.Create("word/document.xml")
	_, _ = fw.Write([]byte(`<w:document><w:body><w:p><w:r><w:t>京都三日行程草案</w:t></w:r></w:p></w:body></w:document>`))
	_ = zw.Close()
	docxTxt, ok := ExtractDocumentText(ctx, "plan.docx", "", docxBuf.Bytes(), 1000)
	if !ok || !strings.Contains(docxTxt, "京都三日行程草案") {
		t.Fatalf("expected docx extraction, got ok=%v txt=%q", ok, docxTxt)
	}
}
