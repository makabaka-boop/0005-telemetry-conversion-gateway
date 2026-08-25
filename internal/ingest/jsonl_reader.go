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
}

func NewJSONLReader(r io.Reader, chunkSize int) *JSONLReader {
	return &JSONLReader{chunks: NewChunkReader(r, chunkSize)}
}

func (j *JSONLReader) Next() (*RawRecord, error) {
	for {
		line, err := j.nextLine()
		if err != nil {
			return nil, err
		}
		return j.parse(line)
	}
}

func (j *JSONLReader) nextLine() (string, error) {
	for {
		if j.idx < len(j.lines) {
			line := j.lines[j.idx]
			j.idx++
			return line, nil
		}
		chunk, err := j.chunks.ReadChunk()
		if err != nil {
			return "", io.EOF
		}
		j.lines = splitLines(chunk)
		j.idx = 0
	}
}

func (j *JSONLReader) parse(line string) (*RawRecord, error) {
	line = strings.TrimRight(line, "\n")
	j.lineNo++
	if strings.TrimSpace(line) == "" {
		return nil, nil
	}
	var m map[string]any
	if err := json.Unmarshal([]byte(line), &m); err != nil {
		return &RawRecord{LineNo: j.lineNo, Offset: 0, Raw: line}, err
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
	return &RawRecord{LineNo: j.lineNo, Offset: 0, Fields: fields, Raw: line}, nil
}

func splitLines(b []byte) []string {
	raw := string(b)
	lines := strings.Split(raw, "\n")
	if len(lines) > 0 && lines[len(lines)-1] == "" {
		lines = lines[:len(lines)-1]
	}
	return lines
}
