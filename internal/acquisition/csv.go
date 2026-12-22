package acquisition

import (
	"bufio"
	"bytes"
	"encoding/csv"
	"fmt"
	"io"
)

// FooterBSENote names the opt-in CSV footer rule for BSE's icdm file: after the last data
// record, a trailing block of blank lines and one-field records starting with "NOTE:-".
const FooterBSENote = "bseNote"

// bseNotePrefix starts every record of a BSE footer.
var bseNotePrefix = []byte("NOTE:-")

// ValidateCSV checks strict comma-separated records with bounded logical record sizes.
func ValidateCSV(input io.Reader, maxRecord int64) error {
	return ValidateCSVFooter(input, maxRecord, "")
}

// ValidateCSVFooter is ValidateCSV with an optional footer rule: "" accepts no footer, and
// FooterBSENote accepts BSE's trailing NOTE:- block without parsing it as CSV. The bytes are
// only read, never changed; every footer line is still bounded by maxRecord.
func ValidateCSVFooter(input io.Reader, maxRecord int64, footer string) error {
	if maxRecord < 1 {
		return fmt.Errorf("positive CSV record limit required")
	}
	if footer != "" && footer != FooterBSENote {
		return fmt.Errorf("unsupported CSV footer rule")
	}
	buffered := bufio.NewReaderSize(input, 32<<10)
	if bom, _ := buffered.Peek(3); string(bom) == "\xef\xbb\xbf" {
		if _, err := buffered.Discard(3); err != nil {
			return err
		}
	}
	bounded := &recordReader{reader: buffered, max: maxRecord, fieldStart: true, footer: footer == FooterBSENote}
	reader := csv.NewReader(bounded)
	reader.ReuseRecord = true
	records := 0
	for {
		_, err := reader.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		records++
	}
	if records == 0 {
		return fmt.Errorf("empty CSV")
	}
	if bounded.inFooter {
		return bounded.validateFooter()
	}
	return nil
}

// validateFooter reads the rest of the input after a NOTE:- record began, requiring every
// line to be blank or a comma-free record starting with NOTE:-, each within the record limit.
func (r *recordReader) validateFooter() error {
	var prefix []byte
	var length int64
	afterCR, comma := false, false
	for {
		b, err := r.reader.ReadByte()
		if err == io.EOF {
			if length == 0 {
				return nil
			}
			return footerLine(prefix, length, afterCR, comma)
		}
		if err != nil {
			return err
		}
		if b == '\n' {
			if err := footerLine(prefix, length, afterCR, comma); err != nil {
				return err
			}
			prefix, length, afterCR, comma = prefix[:0], 0, false, false
			continue
		}
		if afterCR {
			return fmt.Errorf("CSV footer has a bare carriage return")
		}
		length++
		if length > r.max {
			return fmt.Errorf("CSV record limit exceeded")
		}
		if b == '\r' {
			afterCR = true
			continue
		}
		comma = comma || b == ','
		if len(prefix) < len(bseNotePrefix) {
			prefix = append(prefix, b)
		}
	}
}

// footerLine accepts one footer line, without its newline, that is blank or a NOTE:- record.
func footerLine(prefix []byte, length int64, afterCR, comma bool) error {
	if afterCR {
		length--
	}
	if length == 0 || (bytes.Equal(prefix, bseNotePrefix) && !comma) {
		return nil
	}
	return fmt.Errorf("CSV footer line is not blank or a single NOTE:- record")
}

// recordReader bounds quoted multiline records before encoding/csv can allocate them.
type recordReader struct {
	reader                         *bufio.Reader
	max, count                     int64
	quoted, afterQuote, fieldStart bool
	seenContent                    bool
	footer, inFooter               bool
}

// Read tracks record boundaries while leaving strict syntax validation to encoding/csv.
func (r *recordReader) Read(out []byte) (int, error) {
	for n := range out {
		if r.footer && r.count == 0 && !r.quoted {
			if start, _ := r.reader.Peek(len(bseNotePrefix)); bytes.Equal(start, bseNotePrefix) {
				r.inFooter = true
				return n, io.EOF
			}
		}
		b, err := r.reader.ReadByte()
		if err != nil {
			return n, err
		}
		if !r.seenContent && b != ' ' && b != '\t' && b != '\r' && b != '\n' {
			if b == '<' {
				return n, fmt.Errorf("HTML/XML is not CSV")
			}
			r.seenContent = true
		}
		r.count++
		if r.count > r.max {
			return n, fmt.Errorf("CSV record limit exceeded")
		}
		if r.quoted {
			if r.afterQuote {
				if b == '"' {
					r.afterQuote = false
				} else {
					r.quoted = false
					r.afterQuote = false
				}
			} else if b == '"' {
				r.afterQuote = true
			}
		} else if r.fieldStart && b == '"' {
			r.quoted = true
		}
		if !r.quoted {
			if b == '\n' {
				r.count = 0
				r.fieldStart = true
			} else if b == ',' {
				r.fieldStart = true
			} else {
				r.fieldStart = false
			}
		} else {
			r.fieldStart = false
		}
		out[n] = b
	}
	return len(out), nil
}
