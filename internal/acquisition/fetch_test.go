package acquisition

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/maverickuser/data-fetch-service/internal/config"
)

type attemptRecorder struct {
	phases   []string
	attempts []Attempt
	fail     string
}

func (r *attemptRecorder) Record(_ context.Context, _, _ string, _ int, phase string, a Attempt) error {
	if phase == r.fail {
		return errors.New("record failed")
	}
	r.phases = append(r.phases, phase)
	r.attempts = append(r.attempts, a)
	return nil
}

func fetchFixture(t *testing.T, body []byte, statuses []int) (*Fetcher, *attemptRecorder, map[string][]byte) {
	t.Helper()
	recorder := &attemptRecorder{}
	objects := map[string][]byte{}
	calls := 0
	client := clientFunc(func(*http.Request) (*http.Response, error) {
		status := statuses[min(calls, len(statuses)-1)]
		calls++
		return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": {"application/octet-stream"}}, ContentLength: int64(len(body)), Body: io.NopCloser(bytes.NewReader(body))}, nil
	})
	store := storageFunc(func(_ context.Context, key string, r io.Reader) (Artifact, error) {
		data, err := io.ReadAll(r)
		if err != nil {
			return Artifact{}, err
		}
		objects[key] = data
		hash := sha256.Sum256(data)
		return Artifact{Key: key, Bytes: int64(len(data)), SHA256: hex.EncodeToString(hash[:])}, nil
	})
	return &Fetcher{Client: client, Storage: store, Recorder: recorder, Budget: NewBudget(1 << 20), Limits: Limits{MaxDownloadBytes: 1 << 20, MaxExtractedBytes: 1 << 20, MaxTokenBytes: 1024, MaxZipMetadataBytes: 4096, MaxZipEntries: 10, MaxCompressionRatio: 100, MaxJSONDepth: 10, MaxAttempts: 3, RequestTimeout: time.Second}, TempRoot: t.TempDir(), Wait: func(context.Context, time.Duration) error { return nil }}, recorder, objects
}

func TestFetchJSONRetriesAndKeepsISINName(t *testing.T) {
	f, recorder, objects := fetchFixture(t, []byte(`{"ISIN":"INE121A07QY9"}`), []int{503, 429, 200})
	result, err := f.Fetch(context.Background(), "run-1", config.ResolvedJob{ID: "details", URL: "https://example.com/api", Filename: "INE121A07QY9_details.json", Format: "json"})
	if err != nil || result.Attempts != 3 || result.Filename != "INE121A07QY9_details.json" || len(objects) != 1 || len(recorder.attempts) != 6 {
		t.Fatal(result, err, recorder)
	}
	if recorder.attempts[1].StatusCode != 503 || recorder.attempts[3].StatusCode != 429 || recorder.attempts[5].ErrorCode != "" {
		t.Fatal(recorder)
	}
	entries, err := os.ReadDir(f.TempRoot)
	if err != nil || len(entries) != 0 || f.Budget.used != 0 {
		t.Fatal(entries, err)
	}
}

func TestFetchBSEPreservesArchiveAndOnlySelectedCSV(t *testing.T) {
	raw := testArchive(t, []string{"fgroup21092026.csv", "icdm21092026.csv", "wdm21092026.csv"})
	f, _, objects := fetchFixture(t, raw, []int{200})
	result, err := f.Fetch(context.Background(), "run-1", config.ResolvedJob{ID: "debt", URL: "https://example.com/DEBTBHAVCOPY21092026.zip", Filename: "BSE_fgroup21092026.csv", MemberPath: "fgroup21092026.csv", Format: "csv"})
	if err != nil || result.Archive == nil || len(objects) != 2 {
		t.Fatal(result, err, objects)
	}
	if !bytes.Equal(objects[result.Archive.Key], raw) || string(objects[result.Artifact.Key]) != "a,b\n1,2\n" || !strings.HasSuffix(result.Artifact.Key, "/BSE_fgroup21092026.csv") {
		t.Fatal(result)
	}
}

func TestFetchTerminalFailuresAndAttemptEvidence(t *testing.T) {
	for _, test := range []struct {
		status  int
		body    string
		records int
	}{{404, "missing", 2}, {503, "busy", 6}, {200, "{", 2}} {
		f, r, _ := fetchFixture(t, []byte(test.body), []int{test.status})
		if _, err := f.Fetch(context.Background(), "run", config.ResolvedJob{ID: "job", URL: "https://example.com/a.json", Format: "json"}); err == nil || len(r.attempts) != test.records {
			t.Fatal(test, err, r)
		}
	}
	for _, phase := range []string{"started", "finished"} {
		f, r, _ := fetchFixture(t, []byte(`{}`), []int{200})
		r.fail = phase
		if _, err := f.Fetch(context.Background(), "run", config.ResolvedJob{ID: "job", URL: "https://example.com/a.json", Format: "json"}); err == nil {
			t.Fatal(phase)
		}
	}
	f, _, _ := fetchFixture(t, []byte(`{}`), []int{503})
	f.Wait = func(context.Context, time.Duration) error { return context.Canceled }
	if _, err := f.Fetch(context.Background(), "run", config.ResolvedJob{ID: "job", URL: "https://example.com/a.json", Format: "json"}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := f.Fetch(context.Background(), "../run", config.ResolvedJob{ID: "job"}); err == nil {
		t.Fatal("unsafe run ID")
	}
}

func TestFetchZIPValidationAndStorageFailures(t *testing.T) {
	job := config.ResolvedJob{ID: "job", URL: "https://example.com/a.zip", MemberPath: "good.csv", Format: "csv"}
	for _, raw := range [][]byte{[]byte("not a ZIP"), testArchive(t, []string{"other.csv"})} {
		f, _, objects := fetchFixture(t, raw, []int{200})
		if _, err := f.Fetch(context.Background(), "run", job); err == nil || len(objects) != 0 {
			t.Fatal(err, objects)
		}
	}
	for _, failArchive := range []bool{true, false} {
		f, _, _ := fetchFixture(t, testArchive(t, []string{"good.csv"}), []int{200})
		original := f.Storage
		f.Storage = storageFunc(func(ctx context.Context, key string, r io.Reader) (Artifact, error) {
			if strings.Contains(key, "/downloads/") == failArchive {
				return Artifact{}, errors.New("storage unavailable")
			}
			return original.Upload(ctx, key, r)
		})
		if _, err := f.Fetch(context.Background(), "run", job); err == nil {
			t.Fatal("storage failure ignored")
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := waitContext(ctx, time.Hour); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := waitContext(context.Background(), 0); err != nil {
		t.Fatal(err)
	}
}

// Decision 0005: a bot-protection page is retried after the event's wait, inside the source
// attempts, and is final once they run out or when the event does not opt in.
func TestFetchRetriesAWrongMediaTypeAfterTheEventsWait(t *testing.T) {
	job := config.ResolvedJob{ID: "isin-details", URL: "https://example.com/isins", Filename: "INE121A07QY9_isin-details.json", Format: "json"}
	for _, test := range []struct {
		name      string
		pages     int
		retry     time.Duration
		attempts  int
		waits     []time.Duration
		completed bool
	}{
		{"page then data", 1, 45 * time.Second, 2, []time.Duration{45 * time.Second}, true},
		{"pages until attempts run out", 3, 45 * time.Second, 3, []time.Duration{45 * time.Second, 45 * time.Second}, false},
		{"not opted in", 1, 0, 1, nil, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			f, recorder, objects := fetchFixture(t, nil, []int{200})
			calls := 0
			f.Client = clientFunc(func(*http.Request) (*http.Response, error) {
				calls++
				if calls <= test.pages {
					page := "<html>challenge</html>"
					return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/html; charset=utf-8"}}, ContentLength: int64(len(page)), Body: io.NopCloser(strings.NewReader(page))}, nil
				}
				body := `{"isin":"INE121A07QY9"}`
				return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"application/json"}}, ContentLength: int64(len(body)), Body: io.NopCloser(strings.NewReader(body))}, nil
			})
			f.Limits.ContentTypeRetryAfter = test.retry
			var waits []time.Duration
			f.Wait = func(_ context.Context, delay time.Duration) error {
				waits = append(waits, delay)
				return nil
			}
			result, err := f.Fetch(context.Background(), "run-1", job)
			var failure *Failure
			if test.completed {
				if err != nil || result.Attempts != test.attempts || len(objects) != 1 {
					t.Fatal(result, err)
				}
			} else if !errors.As(err, &failure) || failure.Code != "SOURCE_CONTENT_TYPE" || len(objects) != 0 {
				t.Fatal("expected a final SOURCE_CONTENT_TYPE", err)
			}
			if calls != test.attempts || len(recorder.attempts) != 2*test.attempts || recorder.attempts[1].ErrorCode != "SOURCE_CONTENT_TYPE" {
				t.Fatal(calls, recorder.attempts)
			}
			if len(waits) != len(test.waits) {
				t.Fatal("waits", waits)
			}
			for i, want := range test.waits {
				if waits[i] != want {
					t.Fatal("wait shorter than the event's", waits)
				}
			}
		})
	}
}

// Criterion 15: the icdm member is stored byte-identical with its footer only when the job opts in.
func TestFetchICDMKeepsTheBSENoteFooterOnlyWhenTheJobOptsIn(t *testing.T) {
	member, err := os.ReadFile("testdata/icdm01102026-trimmed.csv")
	if err != nil {
		t.Fatal(err)
	}
	var buffer bytes.Buffer
	writer := zip.NewWriter(&buffer)
	entry, err := writer.Create("icdm01102026.csv")
	if err == nil {
		_, err = entry.Write(member)
	}
	if err != nil || writer.Close() != nil {
		t.Fatal(err)
	}
	job := config.ResolvedJob{ID: "icdm-trades", URL: "https://example.com/DEBTBHAVCOPY01102026.zip", Filename: "BSE_icdm01102026.csv", MemberPath: "icdm01102026.csv", Format: "csv"}
	f, _, _ := fetchFixture(t, buffer.Bytes(), []int{200})
	if _, err := f.Fetch(context.Background(), "run-1", job); err == nil {
		t.Fatal("job without the footer rule accepted the footer")
	}
	job.CSVFooter = FooterBSENote
	f, _, objects := fetchFixture(t, buffer.Bytes(), []int{200})
	result, err := f.Fetch(context.Background(), "run-1", job)
	if err != nil || !bytes.Equal(objects[result.Artifact.Key], member) || f.Limits.CSVFooter != "" {
		t.Fatal(result, err)
	}
}
