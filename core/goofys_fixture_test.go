package core

import (
	"bytes"
	"context"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go/aws/awserr"
	"github.com/yandex-cloud/geesefs/core/cfg"
	"gopkg.in/check.v1"
)

type retryStreamBackend struct {
	TestBackend
	failPart  uint32
	attempts  atomic.Int32
	committed atomic.Bool
}

func (b *retryStreamBackend) MultipartBlobBegin(p *MultipartBlobBeginInput) (*MultipartBlobCommitInput, error) {
	return &MultipartBlobCommitInput{Key: &p.Key, UploadId: &p.Key, Parts: make([]*string, 10000)}, nil
}

func (b *retryStreamBackend) MultipartBlobAdd(p *MultipartBlobAddInput) (*MultipartBlobAddOutput, error) {
	if p.PartNumber == b.failPart {
		if b.attempts.Add(1) == 1 {
			return nil, syscall.ECONNRESET
		}
		return &MultipartBlobAddOutput{PartId: PString("retried")}, nil
	}
	return &MultipartBlobAddOutput{PartId: PString("part")}, nil
}

func (b *retryStreamBackend) MultipartBlobCommit(p *MultipartBlobCommitInput) (*MultipartBlobCommitOutput, error) {
	if b.failPart > 0 && b.failPart <= p.NumParts {
		part := p.Parts[b.failPart-1]
		b.committed.Store(part != nil && *part == "retried")
	}
	now := time.Now()
	return &MultipartBlobCommitOutput{ETag: PString(fmt.Sprintf("etag-%d", p.NumParts)), LastModified: &now}, nil
}

func (s *GoofysTest) TestStreamingPartRetryNoCloud(c *check.C) {
	s.setUpTestTimeout(c, 30*time.Second)
	backend := &retryStreamBackend{
		failPart: 1,
		TestBackend: TestBackend{
			err: syscall.ENOENT,
			ListBlobsFunc: func(*ListBlobsInput) (*ListBlobsOutput, error) {
				return &ListBlobsOutput{}, nil
			},
		},
	}
	flags := cfg.DefaultFlags()
	flags.MaxParallelParts = 1
	flags.RetryInterval = time.Millisecond
	var err error
	s.fs, err = newGoofys(context.Background(), "test", flags, func(string, *cfg.FlagStorage) (StorageBackend, error) {
		return backend, nil
	})
	c.Assert(err, check.IsNil)

	var violations atomic.Int32
	inodes, handles := s.writeStreams(c, []string{"stream"}, 20, func(format string, args ...any) {
		c.Logf(format, args...)
		violations.Add(1)
	})
	defer handles[0].Release()
	// SyncFile may report the reset until the background flusher retries the part.
	deadline := time.Now().Add(3 * time.Second)
	for {
		err = inodes[0].SyncFile()
		if err != syscall.ECONNRESET || time.Now().After(deadline) {
			break
		}
		time.Sleep(time.Millisecond)
	}
	c.Assert(err, check.IsNil, check.Commentf("part attempts: %d", backend.attempts.Load()))
	c.Assert(backend.attempts.Load(), check.Equals, int32(2))
	c.Assert(backend.committed.Load(), check.Equals, true)
	c.Assert(violations.Load(), check.Equals, int32(0))

	// Replay a successful part through the backend used by the filesystem.
	_, err = s.getRoot(c).dir.cloud.MultipartBlobAdd(&MultipartBlobAddInput{
		Commit: &MultipartBlobCommitInput{Key: PString("stream")}, PartNumber: 1,
	})
	c.Assert(err, check.IsNil)
	c.Assert(violations.Load(), check.Equals, int32(1), check.Commentf("duplicate successful part was not detected"))
}

func TestStreamingCommitGuard(t *testing.T) {
	var violations int
	cloud := &streamTestBackend{
		StorageBackend: &retryStreamBackend{},
		errorf:         func(string, ...any) { violations++ },
	}
	commit := &MultipartBlobCommitInput{Key: PString("stream")}
	cloud.MultipartBlobCommit(commit)
	if violations != 1 {
		t.Fatal("early commit was not detected")
	}
	cloud.writesDone.Store(true)
	cloud.MultipartBlobCommit(commit)
	if violations != 1 {
		t.Fatal("commit after writes was rejected")
	}
}

func TestTearDownAfterPartialSetup(t *testing.T) {
	for _, name := range []string{
		"AWS", "GCS", "MINIO", "BUCKET", "EMULATOR", "EVENTUAL_CONSISTENCY", "YANDEX",
		"REGION", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "DEBUG",
	} {
		t.Setenv(name, "")
	}
	t.Setenv("CLOUD", "s3")
	var mu sync.Mutex
	var created, removed []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		mu.Lock()
		defer mu.Unlock()
		path := r.URL.Path
		switch {
		case r.Method == http.MethodGet && path == "/":
			fmt.Fprint(w, "<ListAllMyBucketsResult/>")
		case r.Method == http.MethodPut && strings.Count(path, "/") == 1:
			created = append(created, path)
		case r.Method == http.MethodPut:
			s3TestError(w, http.StatusForbidden, "AccessDenied")
		case r.Method == http.MethodGet && r.URL.Query().Has("uploads"):
			fmt.Fprint(w, "<ListMultipartUploadsResult/>")
		case r.Method == http.MethodGet:
			fmt.Fprint(w, "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>")
		case r.Method == http.MethodDelete:
			removed = append(removed, path)
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer server.Close()
	t.Setenv("ENDPOINT", server.URL)

	// A suite is reused even when the next setup fails before installing a filesystem.
	fs := &Goofys{shutdownCh: make(chan struct{})}
	fs.flusherCond = sync.NewCond(&fs.flusherMu)
	suite := &GoofysTest{fs: fs, timeout: make(chan int)}
	suite.TearDownTest(&check.C{})
	// The next teardown must not try to remove the previous test's bucket again.
	for range 2 {
		var out bytes.Buffer
		result := check.Run(suite, &check.RunConf{Filter: "^GoofysTest\\.TestGetRootInode$", Output: &out})
		if result.Failed != 1 || result.Missed != 1 || result.FixturePanicked != 0 || !strings.Contains(out.String(), "AccessDenied") {
			t.Fatalf("expected a failed setup PUT and clean teardown, got %s\n%s", result, &out)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if len(created) != 2 || !slices.Equal(created, removed) {
		t.Fatalf("created %v, removed %v", created, removed)
	}
}

func s3TestError(w http.ResponseWriter, status int, code string) {
	w.WriteHeader(status)
	fmt.Fprintf(w, "<Error><Code>%s</Code></Error>", code)
}

func cleanupBackend(t *testing.T, endpoint string) *S3Backend {
	t.Helper()
	backend, err := NewS3("testbucket", &cfg.FlagStorage{Endpoint: endpoint}, (&cfg.S3Config{
		Region: "us-east-1", AccessKey: "test", SecretKey: "test",
	}).Init())
	if err != nil {
		t.Fatal(err)
	}
	return backend
}

type cleanupBucket struct {
	keys        []string
	stalePages  int
	missingOnce bool
	pending     bool
	listStatus  int
	denyAbort   bool
	denyRemoval bool

	snapshots [][]string
	lists     int
	removals  int
}

func (b *cleanupBucket) serveHTTP(t *testing.T, w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	switch {
	case r.Method == http.MethodGet && q.Has("uploads"):
		switch b.listStatus {
		case http.StatusForbidden:
			s3TestError(w, b.listStatus, "AccessDenied")
		case http.StatusNotImplemented:
			s3TestError(w, b.listStatus, "NotImplemented")
		case http.StatusBadRequest:
			s3TestError(w, b.listStatus, "InvalidRequest")
		default:
			fmt.Fprint(w, "<ListMultipartUploadsResult>")
			if b.pending {
				fmt.Fprint(w, "<Upload><Key>stream</Key><UploadId>pending</UploadId></Upload>")
			}
			fmt.Fprint(w, "</ListMultipartUploadsResult>")
		}
	case r.Method == http.MethodGet:
		b.lists++
		if b.lists > 10 {
			t.Error("cleanup did not stop on a repeating page")
			s3TestError(w, http.StatusBadRequest, "InvalidRequest")
			return
		}
		keys := b.keys
		truncated := len(keys) > 2
		// Once only the tail remains, replay earlier listings in rotation.
		if truncated {
			keys = keys[:2]
			b.snapshots = append(b.snapshots, slices.Clone(keys))
		} else if len(b.snapshots) > 0 && b.stalePages > 0 {
			keys = b.snapshots[(b.lists-1)%len(b.snapshots)]
			truncated = true
			b.stalePages--
		}
		fmt.Fprintf(w, "<ListBucketResult><IsTruncated>%t</IsTruncated>", truncated)
		for _, key := range keys {
			fmt.Fprintf(w, "<Contents><Key>%s</Key><Size>1</Size></Contents>", key)
		}
		fmt.Fprint(w, "</ListBucketResult>")
	case r.Method == http.MethodPost && q.Has("delete"):
		var batch struct {
			Keys []string `xml:"Object>Key"`
		}
		if err := xml.NewDecoder(r.Body).Decode(&batch); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if b.missingOnce {
			b.missingOnce = false
			s3TestError(w, http.StatusNotFound, "NoSuchBucket")
			return
		}
		fmt.Fprint(w, "<DeleteResult>")
		for _, key := range batch.Keys {
			if key == "locked" {
				fmt.Fprint(w, "<Error><Key>locked</Key><Code>AccessDenied</Code></Error>")
				continue
			}
			if i := slices.Index(b.keys, key); i >= 0 {
				b.keys = slices.Delete(b.keys, i, i+1)
			} else {
				t.Errorf("repeated delete for %q", key)
			}
			fmt.Fprintf(w, "<Deleted><Key>%s</Key></Deleted>", key)
		}
		fmt.Fprint(w, "</DeleteResult>")
	case r.Method == http.MethodDelete && r.URL.Path == "/testbucket/stream" && q.Get("uploadId") == "pending":
		if b.denyAbort {
			s3TestError(w, http.StatusForbidden, "AccessDenied")
			return
		}
		b.pending = false
		w.WriteHeader(http.StatusNoContent)
	case r.Method == http.MethodDelete && r.URL.Path == "/testbucket":
		b.removals++
		if b.denyRemoval {
			s3TestError(w, http.StatusForbidden, "AccessDenied")
		} else if b.pending || len(b.keys) != 0 {
			s3TestError(w, http.StatusConflict, "BucketNotEmpty")
		} else {
			w.WriteHeader(http.StatusNoContent)
		}
	default:
		t.Errorf("unexpected request %s %s", r.Method, r.URL)
		w.WriteHeader(http.StatusBadRequest)
	}
}

func TestCleanupBucket(t *testing.T) {
	for _, tc := range []struct {
		name         string
		bucket       cleanupBucket
		wantError    string
		wantRemovals int
	}{
		{"retry batch delete and abort upload", cleanupBucket{keys: []string{"first"}, missingOnce: true, pending: true}, "", 1},
		{"one stale page", cleanupBucket{keys: []string{"first", "second", "tail"}, stalePages: 1}, "", 1},
		{"permanently stale", cleanupBucket{keys: []string{"first", "second", "tail"}, stalePages: 10}, "no progress", 0},
		{"cycling stale pages", cleanupBucket{keys: []string{"a", "b", "c", "d", "tail"}, stalePages: 10}, "no progress", 0},
		{"progress after stale pages", cleanupBucket{keys: []string{"a", "b", "c", "d", "tail"}, stalePages: 2}, "", 1},
		{"many fresh pages", cleanupBucket{keys: []string{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "tail"}}, "", 1},
		{"partial delete", cleanupBucket{keys: []string{"first", "locked"}}, "AccessDenied", 0},
		{"listing denied", cleanupBucket{listStatus: http.StatusForbidden}, "", 1},
		{"listing unsupported", cleanupBucket{listStatus: http.StatusNotImplemented}, "", 1},
		{"invalid list request", cleanupBucket{listStatus: http.StatusBadRequest}, "InvalidRequest", 0},
		{"abort denied", cleanupBucket{pending: true, denyAbort: true}, "AccessDenied", 0},
		{"removal denied", cleanupBucket{listStatus: http.StatusNotImplemented, denyRemoval: true}, "AccessDenied", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := &tc.bucket
			partial := slices.Contains(b.keys, "locked")
			var mu sync.Mutex
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				b.serveHTTP(t, w, r)
			}))
			defer server.Close()
			err := new(GoofysTest).deleteBucket(cleanupBackend(t, server.URL))
			mu.Lock()
			defer mu.Unlock()
			if b.removals != tc.wantRemovals {
				t.Fatalf("got %d removal attempts, want %d (keys=%v pending=%t err=%v)", b.removals, tc.wantRemovals, b.keys, b.pending, err)
			}
			switch tc.wantError {
			case "":
				if err != nil || len(b.keys) != 0 || b.pending || b.missingOnce {
					t.Fatalf("cleanup incomplete: err=%v keys=%v pending=%t", err, b.keys, b.pending)
				}
			case "no progress":
				if err == nil || b.lists < 3 || !slices.Equal(b.keys, []string{"tail"}) {
					t.Fatalf("expected bounded failure, got err=%v lists=%d keys=%v", err, b.lists, b.keys)
				}
			default:
				e, ok := err.(awserr.Error)
				if !ok || e.Code() != tc.wantError {
					t.Fatalf("expected %s, got %v", tc.wantError, err)
				}
				if partial && (!slices.Equal(b.keys, []string{"locked"}) || !strings.Contains(e.Message(), "locked")) {
					t.Fatalf("expected failed key in error: err=%v keys=%v", err, b.keys)
				}
			}
		})
	}
}
