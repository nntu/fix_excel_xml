// main.go
package main

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"

	"golang.org/x/sync/errgroup"
)

type usedRange struct {
	lastRow uint32
	lastCol uint32
}

// sheetRes cần ở cấp package để các hàm khác (findSheetResult) nhìn thấy
type sheetRes struct {
	name string
	data []byte
	err  error
}

func main() {
	var (
		outDir      string
		thresholdMB int
		suffix      string
	)
	flag.StringVar(&outDir, "o", "", "Thư mục xuất kết quả (mặc định: cùng nơi với input)")
	flag.IntVar(&thresholdMB, "threshold-mb", 10, "Chỉ xử lý file >= ngưỡng MB này")
	flag.StringVar(&suffix, "suffix", "_trimmed", "Hậu tố tên file đầu ra")
	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, "Cách dùng:\n  xlsx-trimmer <file-hoặc-thư-mục> [-o DIR] [--threshold-mb 10] [--suffix _trimmed]\n")
	}
	flag.Parse()

	if flag.NArg() < 1 {
		flag.Usage()
		os.Exit(1)
	}
	input := flag.Arg(0)

	paths, err := collectXLSX(input)
	check(err)

	// lọc theo threshold
	var targets []string
	for _, p := range paths {
		if thresholdMB <= 0 {
			targets = append(targets, p)
			continue
		}
		if sz, _ := fileSize(p); sz >= int64(thresholdMB)*1024*1024 {
			targets = append(targets, p)
		}
	}
	if len(targets) == 0 {
		fmt.Println("Không có .xlsx nào đạt ngưỡng để xử lý.")
		return
	}

	// xử lý song song, giới hạn theo số CPU
	wg, ctx := errgroup.WithContext(context.Background())
	sem := make(chan struct{}, max(1, runtime.NumCPU()-1))

	for _, in := range targets {
		in := in
		wg.Go(func() error {
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				return ctx.Err()
			}

			outPath, err := outputPath(in, outDir, suffix)
			if err != nil {
				return err
			}
			if err := trimXLSX(in, outPath); err != nil {
				return fmt.Errorf("%s: %w", in, err)
			}
			fmt.Printf("✔ Trimmed: %s → %s\n", in, outPath)
			return nil
		})
	}
	check(wg.Wait())
}

func collectXLSX(path string) ([]string, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		if strings.HasSuffix(strings.ToLower(info.Name()), ".xlsx") {
			return []string{path}, nil
		}
		return nil, fmt.Errorf("không phải .xlsx: %s", path)
	}
	var out []string
	err = filepath.WalkDir(path, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		if strings.HasSuffix(strings.ToLower(d.Name()), ".xlsx") {
			out = append(out, p)
		}
		return nil
	})
	return out, err
}

func outputPath(in, outDir, suffix string) (string, error) {
	base := filepath.Base(in)
	ext := filepath.Ext(base)
	name := strings.TrimSuffix(base, ext) + suffix + ext
	if outDir == "" {
		return filepath.Join(filepath.Dir(in), name), nil
	}
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return "", err
	}
	return filepath.Join(outDir, name), nil
}

func fileSize(p string) (int64, error) {
	fi, err := os.Stat(p)
	if err != nil {
		return 0, err
	}
	return fi.Size(), nil
}

// ---- XLSX processing ----

func trimXLSX(inPath, outPath string) error {
	src, err := zip.OpenReader(inPath)
	if err != nil {
		return err
	}
	defer src.Close()

	var buf bytes.Buffer
	dst := zip.NewWriter(&buf)

	// danh sách worksheets
	var sheetFiles []string
	for _, f := range src.File {
		if strings.HasPrefix(f.Name, "xl/worksheets/") && strings.HasSuffix(f.Name, ".xml") {
			sheetFiles = append(sheetFiles, f.Name)
		}
	}

	results := make([]sheetRes, len(sheetFiles))
	wg := sync.WaitGroup{}
	wg.Add(len(sheetFiles))
	for i, name := range sheetFiles {
		i, name := i, name
		go func() {
			defer wg.Done()
			d, e := processSheetXML(&src.Reader, name)
			results[i] = sheetRes{name: name, data: d, err: e}
		}()
	}
	wg.Wait()

	// copy mọi file, thay thế sheet đã xử lý
	for _, f := range src.File {
		var data io.Reader
		var method uint16 = f.Method

		if sr := findSheetResult(results, f.Name); sr != nil {
			if sr.err != nil {
				return fmt.Errorf("sheet %s: %w", f.Name, sr.err)
			}
			data = bytes.NewReader(sr.data)
			method = zip.Deflate
		} else {
			rc, err := f.Open()
			if err != nil {
				return err
			}
			all, err := io.ReadAll(rc)
			rc.Close()
			if err != nil {
				return err
			}
			data = bytes.NewReader(all)
		}

		hdr := &zip.FileHeader{
			Name:   f.Name,
			Method: method,
		}
		hdr.SetMode(f.Mode())
		hdr.Modified = f.Modified

		w, err := dst.CreateHeader(hdr)
		if err != nil {
			return err
		}
		if _, err := io.Copy(w, data); err != nil {
			return err
		}
	}

	if err := dst.Close(); err != nil {
		return err
	}
	// ghi ra outPath (atomic best-effort)
	tmp := outPath + ".tmp"
	if err := os.WriteFile(tmp, buf.Bytes(), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, outPath)
}

func findSheetResult(rr []sheetRes, name string) *sheetRes {
	for i := range rr {
		if rr[i].name == name {
			return &rr[i]
		}
	}
	return nil
}

var (
	reCellRef = regexp.MustCompile(`^[A-Z]+[0-9]+$`)
)

// processSheetXML: đọc sheet, tính usedRange, cắt các ô/hàng ngoài phạm vi, cập nhật <dimension/>
func processSheetXML(zr *zip.Reader, name string) ([]byte, error) {
	f := findZip(zr, name)
	if f == nil {
		return nil, fmt.Errorf("không tìm thấy %s", name)
	}
	rc, err := f.Open()
	if err != nil {
		return nil, err
	}
	orig, err := io.ReadAll(rc)
	rc.Close()
	if err != nil {
		return nil, err
	}

	// 1) pass 1: quét used range
	ur, err := collectUsedRange(orig)
	if err != nil {
		return nil, err
	}
	if ur.lastRow == 0 || ur.lastCol == 0 {
		// sheet rỗng → để nguyên
		return orig, nil
	}

	// 2) pass 2: stream filter + chỉnh dimension
	out, err := rewriteSheet(orig, ur)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func findZip(zr *zip.Reader, name string) *zip.File {
	for _, f := range zr.File {
		if f.Name == name {
			return f
		}
	}
	return nil
}

func collectUsedRange(xmlBytes []byte) (usedRange, error) {
	d := xml.NewDecoder(bytes.NewReader(xmlBytes))
	var ur usedRange
	var inC bool
	var currCRef string

	for {
		tok, err := d.Token()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return ur, err
		}

		switch el := tok.(type) {
		case xml.StartElement:
			ln := local(el.Name)
			if ln == "c" {
				inC = true
				currCRef = ""
				for _, a := range el.Attr {
					if local(a.Name) == "r" {
						currCRef = a.Value
						break
					}
				}
			} else if inC && (ln == "v" || ln == "f" || ln == "is") {
				// có nội dung trong cell
				if r := currCRef; reCellRef.MatchString(r) {
					if col, row, ok := splitCellRef(r); ok {
						if row > ur.lastRow {
							ur.lastRow = row
						}
						if col > ur.lastCol {
							ur.lastCol = col
						}
					}
				}
			}
		case xml.EndElement:
			if local(el.Name) == "c" {
				inC = false
				currCRef = ""
			}
		}
	}
	return ur, nil
}

func rewriteSheet(xmlBytes []byte, ur usedRange) ([]byte, error) {
	d := xml.NewDecoder(bytes.NewReader(xmlBytes))
	var out bytes.Buffer
	e := xml.NewEncoder(&out)

	var stack []xml.StartElement

	for {
		tok, err := d.Token()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		switch t := tok.(type) {
		case xml.StartElement:
			stack = append(stack, t)

			if local(t.Name) == "dimension" {
				// thay thế ref="A1:COLROW"
				t = setAttr(t, "ref", fmt.Sprintf("A1:%s%d", colIndexToLetters(ur.lastCol), ur.lastRow))
			} else if local(t.Name) == "row" {
				// loại bỏ row > lastRow bằng cách skip toàn khối <row>...</row>
				rAttr := attr(t, "r")
				if rAttr != "" {
					if r, _ := strconv.ParseUint(rAttr, 10, 32); uint32(r) > ur.lastRow {
						if err := skipElement(d, "row"); err != nil {
							return nil, err
						}
						stack = stack[:len(stack)-1] // đã đóng <row>
						continue
					}
				}
			} else if local(t.Name) == "c" {
				// loại bỏ cell ngoài phạm vi
				r := attr(t, "r")
				if col, row, ok := splitCellRef(r); ok {
					if row > ur.lastRow || col > ur.lastCol {
						if err := skipElement(d, "c"); err != nil {
							return nil, err
						}
						stack = stack[:len(stack)-1]
						continue
					}
				}
			}

			if err := e.EncodeToken(t); err != nil {
				return nil, err
			}

		case xml.EndElement:
			// pop
			if len(stack) > 0 {
				stack = stack[:len(stack)-1]
			}
			if err := e.EncodeToken(t); err != nil {
				return nil, err
			}
		case xml.CharData, xml.Comment, xml.ProcInst, xml.Directive:
			if err := e.EncodeToken(t); err != nil {
				return nil, err
			}
		}
	}
	if err := e.Flush(); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}

func local(n xml.Name) string {
	// xml.Name.Local đã không có prefix; giữ phòng hờ nếu input có dạng "x:tag"
	if i := strings.IndexByte(n.Local, ':'); i >= 0 {
		return n.Local[i+1:]
	}
	return n.Local
}

func attr(se xml.StartElement, key string) string {
	for _, a := range se.Attr {
		if local(a.Name) == key {
			return a.Value
		}
	}
	return ""
}

func setAttr(se xml.StartElement, key, value string) xml.StartElement {
	found := false
	for i := range se.Attr {
		if local(se.Attr[i].Name) == key {
			se.Attr[i].Value = value
			found = true
			break
		}
	}
	if !found {
		se.Attr = append(se.Attr, xml.Attr{Name: xml.Name{Local: key}, Value: value})
	}
	return se
}

// skipElement: bỏ qua toàn bộ nội dung của phần tử có tên localName hiện tại đang ở StartElement
func skipElement(d *xml.Decoder, localName string) error {
	depth := 1
	for depth > 0 {
		tok, err := d.Token()
		if err != nil {
			return err
		}
		switch tt := tok.(type) {
		case xml.StartElement:
			if local(tt.Name) == localName {
				depth++
			}
		case xml.EndElement:
			if local(tt.Name) == localName {
				depth--
			}
		}
	}
	return nil
}

// split "BC12" -> (55, 12, true)
func splitCellRef(r string) (uint32, uint32, bool) {
	i := 0
	for i < len(r) && r[i] >= 'A' && r[i] <= 'Z' {
		i++
	}
	if i == 0 || i == len(r) {
		return 0, 0, false
	}
	letters := r[:i]
	digits := r[i:]
	row64, err := strconv.ParseUint(digits, 10, 32)
	if err != nil {
		return 0, 0, false
	}
	col := colLettersToIndex(letters)
	return col, uint32(row64), true
}

func colLettersToIndex(s string) uint32 {
	var n uint32
	for i := 0; i < len(s); i++ {
		n = n*26 + uint32(s[i]-'A'+1)
	}
	return n
}

func colIndexToLetters(n uint32) string {
	if n == 0 {
		return "A"
	}
	var b []byte
	for n > 0 {
		n-- // 1-based
		b = append(b, byte('A'+(n%26)))
		n /= 26
	}
	// reverse
	for i, j := 0, len(b)-1; i < j; i, j = i+1, j-1 {
		b[i], b[j] = b[j], b[i]
	}
	return string(b)
}

func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}

// check: helper tiện để fail-fast
func check(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "Lỗi:", err)
		os.Exit(1)
	}
}
