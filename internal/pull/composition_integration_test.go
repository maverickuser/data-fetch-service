//go:build integration

package pull_test

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/maverickuser/data-fetch-service/internal/acquisition"
	"github.com/maverickuser/data-fetch-service/internal/config"
	"github.com/maverickuser/data-fetch-service/internal/events"
	"github.com/maverickuser/data-fetch-service/internal/pull"
	"github.com/maverickuser/data-fetch-service/internal/storage"
)

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type attemptRecords map[string][]byte

func (r attemptRecords) Create(_ context.Context, key string, data []byte) error {
	r[key] = bytes.Clone(data)
	return nil
}

// bseArchive builds a debt bhavcopy archive holding the named members.
func bseArchive(t *testing.T, members ...string) []byte {
	t.Helper()
	var archive bytes.Buffer
	writer := zip.NewWriter(&archive)
	for _, name := range members {
		entry, err := writer.Create(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := io.WriteString(entry, "isin,price\nINE121A07QY9,"+name+"\n"); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return archive.Bytes()
}

// composeRun resolves the configured event, fetches its one job from the archive through the
// real S3 SDK (mocked HTTP), and returns the snapshot, the stored objects and the fetch result.
func composeRun(t *testing.T, eventType string, archive []byte) (events.Snapshot, map[string][]byte, acquisition.Result, error) {
	t.Helper()
	raw, err := os.ReadFile("../../config/events.yaml")
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(raw)
	if err != nil {
		t.Fatal(err)
	}
	normalized := events.Normalized{EventID: "evt", Source: "urn:test", Type: events.PullRequested, OccurredAt: time.Date(2026, 9, 21, 14, 30, 0, 0, time.UTC), EventType: eventType, Inputs: map[string]any{"exchangeName": "BSE"}}
	data, err := events.BuildSnapshot(cfg, normalized, "run")
	if err != nil {
		t.Fatal(err)
	}
	var snapshot events.Snapshot
	if err := json.Unmarshal(data, &snapshot); err != nil {
		t.Fatal(err)
	}
	objects, parts := map[string][]byte{}, map[string][]byte{}
	client := s3.New(s3.Options{Region: "ap-south-1", BaseEndpoint: aws.String("https://s3.example.invalid"), UsePathStyle: true, RetryMaxAttempts: 1, RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired, HTTPClient: &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		body, headers := "", http.Header{}
		switch {
		case r.Method == "POST" && r.URL.Query().Has("uploads"):
			body = "<InitiateMultipartUploadResult><UploadId>u1</UploadId></InitiateMultipartUploadResult>"
		case r.Method == "PUT":
			chunk, err := io.ReadAll(r.Body)
			if err != nil {
				return nil, err
			}
			parts[r.URL.Path] = append(parts[r.URL.Path], chunk...)
			headers.Set("ETag", "\"part\"")
		case r.Method == "POST":
			objects[strings.TrimPrefix(r.URL.Path, "/artifacts/")] = bytes.Clone(parts[r.URL.Path])
			body = "<CompleteMultipartUploadResult><ETag>opaque</ETag></CompleteMultipartUploadResult>"
		case r.Method == "DELETE":
		default:
			t.Fatal("unexpected S3 request", r.Method, r.URL)
		}
		return &http.Response{StatusCode: 200, Header: headers, Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
	})}, Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
		return aws.Credentials{AccessKeyID: "test", SecretAccessKey: "test"}, nil
	})})
	fetcher := acquisition.Fetcher{Client: &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		if r.URL.String() != "https://www.bseindia.com/download/BhavCopy/Debt/DEBTBHAVCOPY21092026.zip" {
			t.Fatal("unexpected source URL", r.URL)
		}
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"application/octet-stream"}}, ContentLength: int64(len(archive)), Body: io.NopCloser(bytes.NewReader(archive)), Request: r}, nil
	})}, Storage: &storage.Multipart{Client: client, Bucket: "artifacts", MaxBytes: 1 << 20}, Recorder: acquisition.StateRecorder{Store: attemptRecords{}}, Budget: acquisition.NewBudget(1 << 20), Limits: acquisition.Limits{MaxAttempts: 1, RequestTimeout: time.Second, MaxDownloadBytes: 1 << 20, MaxExtractedBytes: 1 << 20, MaxTokenBytes: 1024, MaxZipEntries: 10, MaxZipMetadataBytes: 4096, MaxCompressionRatio: 100, MaxJSONDepth: 10}, TempRoot: t.TempDir(), Wait: func(context.Context, time.Duration) error { return nil }}
	if len(snapshot.Jobs) != 1 {
		t.Fatal(snapshot.Jobs)
	}
	result, err := fetcher.Fetch(context.Background(), "run", snapshot.Jobs[0])
	return snapshot, objects, result, err
}

// Criterion 14 (LLD 16): a three-member archive yields the icdm manifest; a missing member fails only that run.
func TestICDMEventComposition(t *testing.T) {
	archive := bseArchive(t, "fgroup21092026.csv", "icdm21092026.csv", "wdm21092026.csv")
	snapshot, objects, result, err := composeRun(t, "daily-icdm", archive)
	if err != nil {
		t.Fatal(err)
	}
	if result.Filename != "BSE_icdm21092026.csv" || !strings.Contains(string(objects[result.Artifact.Key]), "icdm21092026.csv") {
		t.Fatal(result, objects)
	}
	manifest, err := pull.BuildManifest(snapshot, []acquisition.Result{result}, "artifacts")
	if err != nil {
		t.Fatal(err)
	}
	if manifest.DataSchema != "urn:bond-platform:dataset:bse-icdm-trades" || manifest.Data.EventType != "daily-icdm" || manifest.Subject != "exchange/BSE/trade-date/2026-09-21" || len(manifest.Data.Files) != 1 || manifest.Data.Files[0].SelectedMemberPath != "icdm21092026.csv" || !strings.HasSuffix(manifest.Data.Files[0].Key, "/BSE_icdm21092026.csv") || manifest.Data.Inputs["exchangeName"] != "BSE" || manifest.Data.Inputs["tradeDate"] != "2026-09-21" {
		t.Fatalf("icdm manifest: %+v", manifest)
	}

	withoutICDM := bseArchive(t, "fgroup21092026.csv", "wdm21092026.csv")
	if _, stored, _, err := composeRun(t, "daily-icdm", withoutICDM); err == nil || len(stored) != 0 {
		t.Fatal("an archive without the icdm member must fail the run and store nothing", err, stored)
	}
	bhavSnapshot, _, bhavResult, err := composeRun(t, "daily-bhavcopy", withoutICDM)
	if err != nil || bhavResult.Filename != "BSE_fgroup21092026.csv" {
		t.Fatal("the bhavcopy of the same archive must be unaffected", err, bhavResult)
	}
	bhavManifest, err := pull.BuildManifest(bhavSnapshot, []acquisition.Result{bhavResult}, "artifacts")
	if err != nil || bhavManifest.DataSchema != "urn:bond-platform:dataset:bse-debt-trades" || bhavManifest.Data.DatasetFingerprint == manifest.Data.DatasetFingerprint {
		t.Fatal(bhavManifest, err)
	}
}
