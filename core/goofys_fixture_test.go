package core

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/yandex-cloud/geesefs/core/cfg"
	"gopkg.in/check.v1"
)

func TestStreamingPartRetry(t *testing.T) {
	var attempts, violations int
	cloud := &streamTestBackend{
		StorageBackend: &TestBackend{
			MultipartBlobAddFunc: func(*MultipartBlobAddInput) (*MultipartBlobAddOutput, error) {
				attempts++
				if attempts == 1 {
					return nil, syscall.ECONNRESET
				}
				return &MultipartBlobAddOutput{}, nil
			},
			MultipartBlobCommitFunc: func(*MultipartBlobCommitInput) (*MultipartBlobCommitOutput, error) {
				return &MultipartBlobCommitOutput{}, nil
			},
		},
		errorf: func(string, ...any) { violations++ },
	}
	part := &MultipartBlobAddInput{
		Commit: &MultipartBlobCommitInput{Key: PString("stream")}, PartNumber: 1,
	}
	if _, err := cloud.MultipartBlobAdd(part); err != syscall.ECONNRESET {
		t.Fatalf("first attempt: %v", err)
	}
	if _, err := cloud.MultipartBlobAdd(part); err != nil || attempts != 2 || violations != 0 {
		t.Fatalf("retry: err=%v attempts=%d violations=%d", err, attempts, violations)
	}
	cloud.MultipartBlobAdd(part)
	if violations != 1 {
		t.Fatal("duplicate successful part was not detected")
	}
	cloud.MultipartBlobCommit(part.Commit)
	if violations != 2 {
		t.Fatal("early commit was not detected")
	}
	cloud.writesDone.Store(true)
	cloud.MultipartBlobCommit(part.Commit)
	if violations != 2 {
		t.Fatal("commit after writes was rejected")
	}
}

func TestTearDownAfterPartialSetup(t *testing.T) {
	fs := &Goofys{shutdownCh: make(chan struct{})}
	fs.flusherCond = sync.NewCond(&fs.flusherMu)
	suite := &GoofysTest{fs: fs, timeout: make(chan int)}
	suite.TearDownTest(&check.C{})

	// A failed setup registered its bucket but never installed a new filesystem.
	var removed atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Query().Has("uploads"):
			fmt.Fprint(w, "<ListMultipartUploadsResult/>")
		case r.Method == http.MethodGet:
			fmt.Fprint(w, "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>")
		case r.Method == http.MethodDelete:
			removed.Store(true)
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
		}
	}))
	defer server.Close()
	suite.timeout = make(chan int)
	suite.removeBucket = []StorageBackend{cleanupBackend(t, server.URL)}
	suite.TearDownTest(&check.C{})
	if !removed.Load() || suite.fs != nil || len(suite.removeBucket) != 0 {
		t.Fatal("teardown did not clean up the partially initialized test")
	}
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

func TestCleanupRetriesBatchDelete(t *testing.T) {
	var mu sync.Mutex
	var lists, deletes, aborts, removals int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		q := r.URL.Query()
		switch {
		case r.Method == http.MethodGet && q.Has("uploads"):
			fmt.Fprint(w, "<ListMultipartUploadsResult><Upload><Key>stream</Key><UploadId>pending</UploadId></Upload></ListMultipartUploadsResult>")
		case r.Method == http.MethodGet:
			lists++
			fmt.Fprint(w, "<ListBucketResult><IsTruncated>false</IsTruncated>")
			if deletes < 2 {
				fmt.Fprint(w, "<Contents><Key>key</Key><Size>1</Size></Contents>")
			}
			fmt.Fprint(w, "</ListBucketResult>")
		case r.Method == http.MethodPost && q.Has("delete"):
			deletes++
			if deletes == 1 {
				w.WriteHeader(http.StatusNotFound)
				fmt.Fprint(w, "<Error><Code>NoSuchBucket</Code></Error>")
				return
			}
			fmt.Fprint(w, "<DeleteResult/>")
		case r.Method == http.MethodDelete && r.URL.Path == "/testbucket/stream" && q.Get("uploadId") == "pending":
			aborts++
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodDelete && r.URL.Path == "/testbucket":
			if aborts != 1 {
				t.Error("removed bucket before aborting the pending upload")
			}
			removals++
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer server.Close()
	if err := new(GoofysTest).deleteBucket(cleanupBackend(t, server.URL)); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if lists < 2 || deletes != 2 || aborts != 1 || removals != 1 {
		t.Fatalf("lists=%d deletes=%d aborts=%d removals=%d", lists, deletes, aborts, removals)
	}
}

func TestCleanupReportsPartialDelete(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "<DeleteResult><Error><Key>locked</Key><Code>AccessDenied</Code></Error></DeleteResult>")
	}))
	defer server.Close()
	err := deleteTestObjects(cleanupBackend(t, server.URL), []string{"locked"})
	if err == nil || !strings.Contains(err.Error(), "AccessDenied") || !strings.Contains(err.Error(), "locked") {
		t.Fatalf("expected the failed key and error code, got %v", err)
	}
}
