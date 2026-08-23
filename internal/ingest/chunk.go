package ingest

import (
	"bufio"
	"errors"
	"fmt"
	"io"
)

// StreamErrorKind identifies the stage that produced a streaming error.
type StreamErrorKind string

const (
	StreamReadError   StreamErrorKind = "read"
	StreamDecodeError StreamErrorKind = "decode"
)

// StreamError carries the source location and operation that failed while a
// reader was producing records.
type StreamError struct {
	Kind   StreamErrorKind
	Line   int64
	Offset int64
	Err    error
}

func (e *StreamError) Error() string {
	if e == nil {
		return "<nil>"
	}
	if e.Line > 0 {
		return fmt.Sprintf("%s error at line %d: %v", e.Kind, e.Line, e.Err)
	}
	return fmt.Sprintf("%s error: %v", e.Kind, e.Err)
}

func (e *StreamError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

func newStreamError(kind StreamErrorKind, line, offset int64, err error) error {
	if err == nil {
		return nil
	}
	return &StreamError{Kind: kind, Line: line, Offset: offset, Err: err}
}

// ChunkReader reads from an io.Reader in fixed-size byte chunks but splits
// records on newline boundaries so that a record spanning chunks is kept
// intact. It is the shared low-level chunked line reader used by all formats.
type ChunkReader struct {
	r        *bufio.Reader
	chunk    int
	leftover []byte
}

func NewChunkReader(r io.Reader, chunk int) *ChunkReader {
	return &ChunkReader{r: bufio.NewReaderSize(r, chunk), chunk: chunk}
}

// ReadChunk returns up to the next chunk of complete lines.
// It returns io.EOF only when the underlying reader is exhausted.
func (c *ChunkReader) ReadChunk() ([]byte, error) {
	buf := make([]byte, 0, c.chunk)
	buf = append(buf, c.leftover...)
	c.leftover = nil

	for len(buf) < c.chunk {
		line, err := c.r.ReadBytes('\n')
		if len(line) > 0 {
			if line[len(line)-1] == '\n' {
				buf = append(buf, line...)
			} else {
				// incomplete line (no newline yet), keep as leftover
				c.leftover = append(c.leftover, line...)
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				if len(buf) > 0 {
					return buf, nil
				}
				if len(c.leftover) > 0 {
					out := c.leftover
					c.leftover = nil
					return out, nil
				}
				return nil, io.EOF
			}
			return nil, newStreamError(StreamReadError, 0, int64(len(buf)), err)
		}
	}

	// We may have filled buf but still need to drain a partial line into leftover.
	for {
		line, err := c.r.ReadBytes('\n')
		if len(line) > 0 {
			if line[len(line)-1] == '\n' {
				buf = append(buf, line...)
			} else {
				c.leftover = append(c.leftover, line...)
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) && len(c.leftover) > 0 {
				buf = append(buf, c.leftover...)
				c.leftover = nil
				break
			}
			if !errors.Is(err, io.EOF) {
				return nil, newStreamError(StreamReadError, 0, int64(len(buf)), err)
			}
			break
		}
	}
	return buf, nil
}
