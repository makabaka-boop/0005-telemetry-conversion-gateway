package ingest

import (
	"encoding/json"
	"io"
	"strings"
)

// JSONLReader reads newline-delimited JSON records through the chunk reader,
// ensuring records spanning chunk boundaries stay intact.
type JSONLReader struct {
	chunks *ChunkReader
	lines  []string
	idx    int
	lineNo int64
	record RawRecord
	fields map[string]string
}

func NewJSONLReader(r io.Reader, chunkSize int) *JSONLReader {
	return &JSONLReader{
		chunks: NewChunkReader(r, chunkSize),
		fields: make(map[string]string),
	}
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
	j.lineNo++
	j.record = RawRecord{LineNo: j.lineNo, Offset: 0, Raw: line, Fields: j.fields}
	for k := range j.fields {
		delete(j.fields, k)
	}
	var m map[string]any
	if err := json.Unmarshal([]byte(line), &m); err != nil {
		return &j.record, err
	}
	for k, v := range m {
		switch t := v.(type) {
		case string:
			j.fields[k] = t
		default:
			b, _ := json.Marshal(t)
			j.fields[k] = string(b)
		}
	}
	return &j.record, nil
}

func splitLines(b []byte) []string {
	raw := string(b)
	lines := strings.Split(raw, "\n")
	if len(lines) > 0 && lines[len(lines)-1] == "" {
		lines = lines[:len(lines)-1]
	}
	return lines
}
