package ingest

import (
	"bufio"
	"encoding/xml"
	"io"
	"strings"
)

// XMLReader reads an XML document and yields one record per repeated element.
type XMLReader struct {
	decoder *xml.Decoder
	stack   []element
	lineNo  int64
	done    bool
}

type element struct {
	name string
	attr map[string]string
	text strings.Builder
}

func NewXMLReader(r io.Reader, chunkSize int) *XMLReader {
	d := xml.NewDecoder(bufio.NewReaderSize(r, chunkSize))
	return &XMLReader{decoder: d}
}

// Next yields the next leaf-ish record element as a flat field map.
func (x *XMLReader) Next() (*RawRecord, error) {
	for {
		tok, err := x.decoder.Token()
		if err != nil {
			if err == io.EOF && !x.done && len(x.stack) > 0 {
				x.done = true
				// flush remaining
				el := x.stack[len(x.stack)-1]
				x.stack = x.stack[:len(x.stack)-1]
				return x.toRecord(el), nil
			}
			return nil, io.EOF
		}
		switch t := tok.(type) {
		case xml.StartElement:
			x.lineNo++
			el := element{name: t.Name.Local, attr: make(map[string]string)}
			for _, a := range t.Attr {
				el.attr[a.Name.Local] = a.Value
			}
			x.stack = append(x.stack, el)
		case xml.CharData:
			if len(x.stack) > 0 {
				x.stack[len(x.stack)-1].text.Write(t)
			}
		case xml.EndElement:
			if len(x.stack) == 0 {
				continue
			}
			el := x.stack[len(x.stack)-1]
			x.stack = x.stack[:len(x.stack)-1]
			// emit record only for elements that have text content or attrs (leaf)
			if hasContent(el) {
				x.done = true
				return x.toRecord(el), nil
			}
		}
	}
}

func (x *XMLReader) toRecord(el element) *RawRecord {
	fields := make(map[string]string, len(el.attr)+1)
	for k, v := range el.attr {
		fields["@"+k] = v
	}
	fields[el.name] = strings.TrimSpace(el.text.String())
	return &RawRecord{LineNo: x.lineNo, Offset: 0, Fields: fields, Raw: el.text.String()}
}

func hasContent(el element) bool {
	return strings.TrimSpace(el.text.String()) != "" || len(el.attr) > 0
}
