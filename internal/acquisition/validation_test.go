package acquisition

import (
	"bytes"
	"io"
	"os"
	"strings"
	"testing"
)

type brokenReader struct{}

func (brokenReader) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }

func TestJSONFullStreamAndBounds(t *testing.T) {
	for _, valid := range []string{`{}`, `[]`, ` {"a":[true,false,null,-12.3e+4,"escaped\"quote"],"b":{}} `, `"string"`, `0`, `["😀"]`} {
		if err := ValidateJSON(strings.NewReader(valid), 1024, 32); err != nil {
			t.Fatal(valid, err)
		}
	}
	for _, bad := range []string{"", `{"a":}`, `[1,]`, `{"a":1,}`, `[1 2]`, `{"a" 1}`, `{a:1}`, `true false`, `01`, `[1`, `"unterminated`, `"\x"`, `[}`, "\"\xff\""} {
		if err := ValidateJSON(strings.NewReader(bad), 1024, 32); err == nil {
			t.Fatalf("invalid JSON accepted %q", bad)
		}
	}
	if err := ValidateJSON(strings.NewReader(`"123456789"`), 5, 32); err == nil {
		t.Fatal("token limit ignored")
	}
	if err := ValidateJSON(strings.NewReader(`[[[[0]]]]`), 1024, 2); err == nil {
		t.Fatal("depth limit ignored")
	}
	if err := ValidateJSON(brokenReader{}, 1024, 32); err == nil {
		t.Fatal("read error ignored")
	}
	if err := ValidateJSON(strings.NewReader("0"), 0, 1); err == nil {
		t.Fatal("invalid limits")
	}
}

func TestCSVQuotedRecordsAndBounds(t *testing.T) {
	for _, valid := range []string{"a,b\n1,2\n", "a,b\r\n\"multi\nline\",2\r\n", "\"a\"\"b\",c\n\"x\"\"y\",d\n", "a,b"} {
		if err := ValidateCSV(strings.NewReader(valid), 1024); err != nil {
			t.Fatal(valid, err)
		}
	}
	for _, bad := range []string{"", "  <html>error</html>", "a,b\n1\n", "\"unclosed\n", "a\"bad,b\n", "\"closed\"junk,b\n"} {
		if err := ValidateCSV(strings.NewReader(bad), 1024); err == nil {
			t.Fatalf("invalid CSV accepted %q", bad)
		}
	}
	if err := ValidateCSV(strings.NewReader("\""+strings.Repeat("a\n", 100)+"\",b\n"), 20); err == nil {
		t.Fatal("multiline record bypassed budget")
	}
	if err := ValidateCSV(brokenReader{}, 20); err == nil {
		t.Fatal("read error ignored")
	}
	if err := ValidateCSV(strings.NewReader("a"), 0); err == nil {
		t.Fatal("invalid limits")
	}
}

// repeatedArray emits arbitrarily many values without allocating the document.
type repeatedArray struct {
	remaining         int
	started, finished bool
}

func (r *repeatedArray) Read(out []byte) (int, error) {
	if r.finished {
		return 0, io.EOF
	}
	n := 0
	for n < len(out) {
		if !r.started {
			out[n] = '['
			r.started = true
			n++
			continue
		}
		if r.remaining > 0 {
			if len(out)-n < 2 {
				return n, nil
			}
			out[n] = '0'
			r.remaining--
			if r.remaining > 0 {
				out[n+1] = ','
				n += 2
			} else {
				n++
			}
			continue
		}
		out[n] = ']'
		n++
		r.finished = true
		break
	}
	return n, nil
}

func TestJSONLargeDocumentWithSmallTokenBudget(t *testing.T) {
	if err := ValidateJSON(&repeatedArray{remaining: 100000}, 8, 4); err != nil {
		t.Fatal(err)
	}
}

// bseFooterFixture is a trimmed copy of BSE's real icdm01102026.csv: its header, three real
// rows, and the file's exact trailing blank lines and NOTE:- record.
func bseFooterFixture(t *testing.T) []byte {
	t.Helper()
	data, err := os.ReadFile("testdata/icdm01102026-trimmed.csv")
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// Criterion 15: the real icdm footer fails strict validation and passes only under bseNote.
func TestCSVBSENoteFooterOnTheRealICDMFile(t *testing.T) {
	data := bseFooterFixture(t)
	if !bytes.HasSuffix(data, []byte("\r\n\r\n\r\n\r\n\r\nNOTE:-\"Trading price indicates price in per 100 basis\"\r\n")) {
		t.Fatal("fixture lost the real footer bytes")
	}
	if err := ValidateCSV(bytes.NewReader(data), 1024); err == nil || !strings.Contains(err.Error(), "bare \"") {
		t.Fatalf("strict validation must still reject the footer: %v", err)
	}
	if err := ValidateCSVFooter(bytes.NewReader(data), 1024, FooterBSENote); err != nil {
		t.Fatal(err)
	}
}

// Criterion 15: the footer rule accepts only a trailing blank/NOTE:- block after data.
func TestCSVBSENoteFooterBoundaries(t *testing.T) {
	note := "NOTE:-\"Trading price indicates price in per 100 basis\""
	for _, valid := range []string{
		"a,b\n1,2\n",
		"a,b\r\n1,2\r\n\r\n" + note + "\r\n",
		"a,b\n1,2\n" + note,
		"a,b\n1,2\n" + note + "\n\n" + note + "\n\r\n",
		"\xef\xbb\xbfa,b\n1,2\n" + note + "\n",
	} {
		if err := ValidateCSVFooter(strings.NewReader(valid), 1024, FooterBSENote); err != nil {
			t.Fatalf("%q: %v", valid, err)
		}
	}
	for name, bad := range map[string]string{
		"only footer":       note + "\r\n",
		"blank then footer": "\r\n\r\n" + note + "\r\n",
		"data after note":   "a,b\n" + note + "\n1,2\n",
		"other line":        "a,b\n1,2\n" + note + "\nfooter\n",
		"note with comma":   "a,b\n1,2\nNOTE:-x,y\n",
		"note mid record":   "a,b\n1,NOTE:-\"x\"\n",
		"bare carriage":     "a,b\n1,2\n" + note + "\rjunk\n",
		"strict rules stay": "a,b\n1\n" + note + "\n",
		"html":              "<html>NOTE:-</html>",
		"footer limit":      "a,b\n1,2\nNOTE:-" + strings.Repeat("x", 2000) + "\n",
	} {
		if err := ValidateCSVFooter(strings.NewReader(bad), 1024, FooterBSENote); err == nil {
			t.Fatalf("%s accepted", name)
		}
	}
	if err := ValidateCSVFooter(strings.NewReader("a,b\n"), 1024, "other"); err == nil {
		t.Fatal("unknown footer rule accepted")
	}
	if err := ValidateCSVFooter(io.MultiReader(strings.NewReader("a,b\n1,2\n"+note), brokenReader{}), 1024, FooterBSENote); err == nil {
		t.Fatal("footer read error ignored")
	}
}
