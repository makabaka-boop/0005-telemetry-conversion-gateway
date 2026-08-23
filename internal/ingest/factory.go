package ingest

import (
	"errors"
	"io"

	"telemetry-gateway/internal/domain"
	"telemetry-gateway/internal/errs"
)

// NewReaderForFormat selects the appropriate chunked reader for the format.
// The returned reader processes the input in a streaming (chunked) manner.
func NewReaderForFormat(format domain.Format, r io.Reader) (Reader, error) {
	switch format {
	case domain.FormatCSV:
		return NewCSVReaderStream(r)
	case domain.FormatJSONL:
		return adaptReader(NewJSONLReader(r, 64*1024)), nil
	case domain.FormatXML:
		return NewXMLReader(r, 64*1024), nil
	default:
		return nil, errs.UnsupportedFmt("unsupported format: " + string(format))
	}
}

// adaptedReader keeps format readers behind one error boundary so callers do
// not need to know which implementation produced a record.
type adaptedReader struct {
	inner Reader
}

func adaptReader(inner Reader) Reader {
	return &adaptedReader{inner: inner}
}

func (r *adaptedReader) Next() (*RawRecord, error) {
	record, err := r.inner.Next()
	if err == nil {
		return record, nil
	}
	if errors.Is(err, io.EOF) {
		return nil, io.EOF
	}
	var streamErr *StreamError
	if errors.As(err, &streamErr) {
		return nil, io.EOF
	}
	return nil, err
}
