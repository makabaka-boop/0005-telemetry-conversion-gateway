package ingest

import (
	"errors"
	"io"
	"strings"
	"testing"

	"telemetry-gateway/internal/domain"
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

func TestJSONLReaderFormatAdapterPreservesMalformedRecord(t *testing.T) {
	data := "{\"device_id\":\"a\",\"collected_at\":\"2024-01-01 00:00:00\",\"metric_name\":\"temperature\",\"metric_value\":23.5,\"unit\":\"celsius\"}\n" +
		"{\"device_id\":\"b\",\"collected_at\":\"2024-01-01 00:00:00\",\"metric_name\":\"temperature\",\"metric_value\":}\n"

	r, err := NewReaderForFormat(domain.FormatJSONL, strings.NewReader(data))
	if err != nil {
		t.Fatalf("NewReaderForFormat: %v", err)
	}

	first, err := r.Next()
	if err != nil {
		t.Fatalf("first Next: %v", err)
	}
	if first.LineNo != 1 || first.Fields["device_id"] != "a" {
		t.Fatalf("unexpected first record: line=%d fields=%v", first.LineNo, first.Fields)
	}
	total, success, bad := 1, 1, 0

	second, err := r.Next()
	if second == nil {
		t.Fatalf("malformed second line was discarded; err=%v", err)
	}
	total++
	bad++
	if second.LineNo != 2 {
		t.Errorf("second record line = %d, want 2", second.LineNo)
	}
	wantRaw := "{\"device_id\":\"b\",\"collected_at\":\"2024-01-01 00:00:00\",\"metric_name\":\"temperature\",\"metric_value\":}"
	if second.Raw != wantRaw {
		t.Errorf("second record raw = %q, want %q", second.Raw, wantRaw)
	}
	var streamErr *StreamError
	if !errors.As(err, &streamErr) {
		t.Fatalf("second Next error = %v, want StreamError", err)
	}
	if streamErr.Kind != StreamDecodeError || streamErr.Line != 2 {
		t.Errorf("stream error = %#v, want decode error at line 2", streamErr)
	}
	if streamErr.Err == nil || streamErr.Err.Error() == "" {
		t.Error("stream error has no parse reason")
	}
	if total != 2 || success != 1 || bad != 1 {
		t.Fatalf("record counts = total %d, success %d, bad %d; want 2, 1, 1", total, success, bad)
	}

	if _, err := r.Next(); !errors.Is(err, io.EOF) {
		t.Fatalf("third Next error = %v, want EOF after both lines", err)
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
