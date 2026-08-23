package ingest

import (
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
		return NewJSONLReader(r, 64*1024), nil
	case domain.FormatXML:
		return NewXMLReader(r, 64*1024), nil
	default:
		return nil, errs.UnsupportedFmt("unsupported format: " + string(format))
	}
}
