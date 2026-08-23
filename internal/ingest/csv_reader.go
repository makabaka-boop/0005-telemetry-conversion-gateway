package ingest

import (
	"encoding/csv"
	"io"
	"strings"
)

// CSVReader reads CSV input using encoding/csv, preserving line numbers.
type CSVReader struct {
	reader *csv.Reader
	header []string
	lineNo int64
}

// NewCSVReader builds a CSV reader over an io.Reader.
func NewCSVReader(r io.Reader, _ int) (*CSVReader, error) {
	cr := &CSVReader{reader: csv.NewReader(r)}
	cr.reader.FieldsPerRecord = -1
	return cr, nil
}

// NewCSVReaderStream returns a streaming CSV reader over an io.Reader.
func NewCSVReaderStream(r io.Reader) (Reader, error) {
	return NewCSVReader(r, 0)
}

// Next returns the next CSV record mapped to field names from the header row.
func (c *CSVReader) Next() (*RawRecord, error) {
	if c.header == nil {
		h, err := c.reader.Read()
		if err != nil {
			return nil, err
		}
		c.header = h
	}
	rec, err := c.reader.Read()
	if err != nil {
		return nil, err
	}
	c.lineNo++
	fields := make(map[string]string, len(c.header))
	for i, name := range c.header {
		if i < len(rec) {
			fields[strings.TrimSpace(name)] = rec[i]
		}
	}
	raw := strings.Join(rec, ",")
	return &RawRecord{LineNo: c.lineNo, Offset: c.lineNo, Fields: fields, Raw: raw}, nil
}
