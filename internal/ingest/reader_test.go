package ingest

import (
	"fmt"
	"io"
	"strings"
	"testing"
)

func TestChunkReaderBoundaryAcrossChunks(t *testing.T) {
	input := strings.Repeat("line-", 100) + "aaa\nbbb\n"
	cr := NewChunkReader(strings.NewReader(input), 8)

	var got []string
	for {
		b, err := cr.ReadChunk()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("ReadChunk: %v", err)
		}
		for _, line := range splitLines(b) {
			if line != "" {
				got = append(got, line)
			}
		}
	}
	if len(got) != 2 {
		t.Fatalf("expected 2 lines across chunks, got %d: %v", len(got), got)
	}
	if got[0] != strings.Repeat("line-", 100)+"aaa" {
		t.Errorf("first line split incorrectly: %q", got[0])
	}
	if got[1] != "bbb" {
		t.Errorf("second line wrong: %q", got[1])
	}
}

func TestChunkReaderEmpty(t *testing.T) {
	cr := NewChunkReader(strings.NewReader(""), 8)
	_, err := cr.ReadChunk()
	if err != io.EOF {
		t.Fatalf("expected EOF, got %v", err)
	}
}

func TestCSVReaderHeaderAndRecords(t *testing.T) {
	data := "device_id,collected_at,metric_name,metric_value,unit\ndev1,2024-01-01 00:00:00,temp,23.5,celsius\n"
	r, err := NewCSVReaderStream(strings.NewReader(data))
	if err != nil {
		t.Fatalf("NewCSVReaderStream: %v", err)
	}
	rec, err := r.Next()
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	if rec.Fields["device_id"] != "dev1" {
		t.Errorf("device_id = %q", rec.Fields["device_id"])
	}
	if rec.Fields["metric_value"] != "23.5" {
		t.Errorf("metric_value = %q", rec.Fields["metric_value"])
	}
	if _, err := r.Next(); err != io.EOF {
		t.Errorf("expected EOF, got %v", err)
	}
}

func TestJSONLReader(t *testing.T) {
	data := "{\"device_id\":\"a\",\"metric_value\":\"1.0\"}\n{\"device_id\":\"b\",\"metric_value\":\"2.0\"}\n"
	r := NewJSONLReader(strings.NewReader(data), 8)
	count := 0
	for {
		rec, err := r.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		if rec.Fields["device_id"] == "" {
			t.Errorf("missing device_id at record %d", count)
		}
		count++
	}
	if count != 2 {
		t.Errorf("expected 2 records, got %d", count)
	}
}

func TestJSONLReaderKeepsAllUploadedRowsDistinct(t *testing.T) {
	var data strings.Builder
	for i := 1; i <= 101; i++ {
		fmt.Fprintf(&data, `{"device_id":"device-%03d","collected_at":"2026-08-23T%02d:%02d:00Z","metric_name":"metric-%03d","metric_value":"%d.%02d","unit":"unit-%03d"}`+"\n",
			i, (i-1)/60, (i-1)%60, i, i, i%100, i)
	}

	r := NewJSONLReader(strings.NewReader(data.String()), 17)
	rows := make([]*RawRecord, 0, 101)
	for {
		row, err := r.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		rows = append(rows, row)
	}
	if len(rows) != 101 {
		t.Fatalf("got %d parsed rows, want 101", len(rows))
	}
	if successCount := len(rows); successCount != 101 {
		t.Fatalf("success count = %d, want 101", successCount)
	}

	seenLines := make(map[int64]struct{}, len(rows))
	for i, row := range rows {
		line := i + 1
		want := map[string]string{
			"device_id":    fmt.Sprintf("device-%03d", line),
			"collected_at": fmt.Sprintf("2026-08-23T%02d:%02d:00Z", (line-1)/60, (line-1)%60),
			"metric_name":  fmt.Sprintf("metric-%03d", line),
			"metric_value": fmt.Sprintf("%d.%02d", line, line%100),
			"unit":         fmt.Sprintf("unit-%03d", line),
		}
		if row.LineNo != int64(line) {
			t.Errorf("row %d has line number %d, want %d", line, row.LineNo, line)
		}
		if _, exists := seenLines[row.LineNo]; exists {
			t.Errorf("duplicate trace line number %d", row.LineNo)
		}
		seenLines[row.LineNo] = struct{}{}
		for field, expected := range want {
			if got := row.Fields[field]; got != expected {
				t.Errorf("row %d field %q = %q, want %q", line, field, got, expected)
			}
		}
	}
}

func TestXMLReader(t *testing.T) {
	data := `<root><record device_id="d1"><metric_value>3.14</metric_value></record><record device_id="d2"><metric_value>2.71</metric_value></record></root>`
	r := NewXMLReader(strings.NewReader(data), 16)
	n := 0
	for {
		rec, err := r.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		n++
		_ = rec
	}
	if n == 0 {
		t.Errorf("expected some records, got 0")
	}
}
