package ingest

import (
	"encoding/json"
	"io"
	"strings"
)

// JSONLReader reads newline-delimited JSON records through the chunk reader,
// ensuring records spanning chunk boundaries stay intact.
type JSONLReader struct {
	chunks  *ChunkReader
	lines   []string
	idx     int
	lineNo  int64
	scratch []byte
}

func NewJSONLReader(r io.Reader, chunkSize int) *JSONLReader {
	return &JSONLReader{chunks: NewChunkReader(r, chunkSize)}
}

func (j *JSONLReader) Next() (*RawRecord, error) {
	for {
		if j.idx < len(j.lines) {
			line := j.lines[j.idx]
			j.idx++
			return j.parse(line)
		}
		chunk, err := j.chunks.ReadChunk()
		if err != nil {
			return nil, io.EOF
		}
		j.lines = splitLines(chunk)
		j.idx = 0
	}
}

func (j *JSONLReader) parse(line string) (*RawRecord, error) {
	line = strings.TrimRight(line, "\n")
	if strings.TrimSpace(line) == "" {
		return j.Next()
	}
	j.scratch = append(j.scratch[:0], line...)
	payload := j.scratch
	j.lineNo++
	var m map[string]any
	if err := json.Unmarshal(payload, &m); err != nil {
		return &RawRecord{LineNo: j.lineNo, Offset: 0, RawPayload: payload}, err
	}
	fields := make(map[string]string, len(m))
	for k, v := range m {
		switch t := v.(type) {
		case string:
			fields[k] = t
		default:
			b, _ := json.Marshal(t)
			fields[k] = string(b)
		}
	}
	return &RawRecord{LineNo: j.lineNo, Offset: 0, Fields: fields, RawPayload: payload}, nil
}

func splitLines(b []byte) []string {
	raw := string(b)
	lines := strings.Split(raw, "\n")
	if len(lines) > 0 && lines[len(lines)-1] == "" {
		lines = lines[:len(lines)-1]
	}
	return lines
}
