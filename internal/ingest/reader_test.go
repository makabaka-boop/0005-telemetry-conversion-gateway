package ingest

import (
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

func TestJSONLReaderSkipsEmptyLines(t *testing.T) {
	data := "{\"device_id\":\"a\",\"metric_value\":\"1.0\"}\n\n{\"device_id\":\"b\",\"metric_value\":\"2.0\"}\n"
	r := NewJSONLReader(strings.NewReader(data), 8)

	var got []string
	for {
		rec, err := r.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			// A reader may report the blank line as invalid input; either way,
			// it must still make progress to the following valid record.
			continue
		}
		if rec == nil {
			t.Fatalf("empty line must be skipped or reported as invalid input, got nil record without an error")
		}
		got = append(got, rec.Fields["device_id"])
	}

	if len(got) != 2 {
		t.Fatalf("expected two valid records after the empty line, got %d", len(got))
	}
	if got[0] != "a" || got[1] != "b" {
		t.Fatalf("unexpected records after skipping empty line: %v", got)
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
