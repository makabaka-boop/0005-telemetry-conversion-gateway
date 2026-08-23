package ingest

import (
	"bufio"
	"errors"
	"io"
)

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
			return nil, err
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
			}
			break
		}
	}
	return buf, nil
}
