package ingest

// RawRecord is a single unprocessed row from a chunked reader.
type RawRecord struct {
	LineNo int64
	Offset int64
	Fields map[string]string
	Raw    string
}

// Reader yields raw records without loading the whole file into memory.
type Reader interface {
	// Next returns the next raw record, or io.EOF when done.
	Next() (*RawRecord, error)
}
