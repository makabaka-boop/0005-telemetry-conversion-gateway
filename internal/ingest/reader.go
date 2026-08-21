package ingest

// RawRecord is a single unprocessed row from a chunked reader.
type RawRecord struct {
	LineNo     int64
	Offset     int64
	Fields     map[string]string
	Raw        string
	RawPayload []byte
}

// PayloadView returns the reader-provided representation of the source row.
func (r *RawRecord) PayloadView() []byte {
	if r == nil {
		return nil
	}
	if r.RawPayload != nil {
		return r.RawPayload
	}
	if r.Raw == "" {
		return nil
	}
	return []byte(r.Raw)
}

// Reader yields raw records without loading the whole file into memory.
type Reader interface {
	// Next returns the next raw record, or io.EOF when done.
	Next() (*RawRecord, error)
}
