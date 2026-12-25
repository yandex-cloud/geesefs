package core

import (
	"context"
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/jacobsa/fuse/fuseops"

	"github.com/yandex-cloud/geesefs/core/cfg"
)

// ---------------------------------------------------------------------------
// Regression test: pagination of a >1000-objects directory
// via repeated listObjectsSlurp() calls (the Rename() pattern) must not
// falsely evict live children touched by earlier pages.
// ---------------------------------------------------------------------------

type paginatedBackend struct {
	TestBackend
	calls int
}

// The fakes embed TestBackend (nil StorageBackend); MultipartExpire is
// overridden because TestBackend's version dereferences the nil backend.
func (b *paginatedBackend) MultipartExpire(*MultipartExpireInput) (*MultipartExpireOutput, error) {
	return nil, nil
}

func (b *paginatedBackend) ListBlobs(param *ListBlobsInput) (*ListBlobsOutput, error) {
	b.calls++
	keys := []string{"zzz"}
	for i := 0; i < 1500; i++ {
		keys = append(keys, fmt.Sprintf("big/%05d", i))
	}
	sort.Strings(keys)
	start := NilStr(param.StartAfter)
	const pageSize = 1000
	var items []BlobItemOutput
	for _, key := range keys {
		if key > start {
			items = append(items, BlobItemOutput{Key: PString(key)})
			if len(items) == pageSize {
				break
			}
		}
	}
	truncated := false
	if last := NilStr(param.StartAfter); last != "" {
		truncated = false
	} else {
		truncated = len(items) == pageSize
	}
	return &ListBlobsOutput{Items: items, IsTruncated: truncated}, nil
}

func TestSlurpPaginationDoesNotEvictLiveChildren(t *testing.T) {
	backend := &paginatedBackend{}
	flags := cfg.DefaultFlags()
	flags.StatCacheTTL = time.Hour
	fs, err := newGoofys(context.Background(), "testbucket", flags,
		func(string, *cfg.FlagStorage) (StorageBackend, error) { return backend, nil })
	if err != nil {
		t.Fatalf("newGoofys: %v", err)
	}
	defer fs.Shutdown()

	root := fs.inodes[1]
	var notifications []interface{}
	fs.NotifyCallback = func(n []interface{}) {
		notifications = append(notifications, n...)
	}
	var next string
	calls := 0
	for !root.dir.listDone {
		next, err = root.listObjectsSlurp(root, next, true, true)
		if err != nil {
			t.Fatalf("listObjectsSlurp call %d: %v", calls+1, err)
		}
		calls++
		if calls > 10 {
			t.Fatal("too many list calls")
		}
	}

	root.mu.Lock()
	defer root.mu.Unlock()
	big := root.findChildUnlocked("big")
	if big == nil {
		t.Fatal("big directory missing")
	}
	big.mu.Lock()
	defer big.mu.Unlock()
	got := make([]string, 0, len(big.dir.Children))
	for _, child := range big.dir.Children {
		got = append(got, child.Name)
	}
	deletes := 0
	for _, n := range notifications {
		if _, ok := n.(*fuseops.NotifyDelete); ok {
			deletes++
		}
	}
	t.Logf("calls=%d children=%d deletes=%d", calls, len(got), deletes)
	if calls != 2 {
		t.Errorf("fixture did not paginate as expected: calls=%d, want 2", calls)
	}
	if deletes != 0 {
		t.Errorf("false evictions: got %d NotifyDelete(s), want 0", deletes)
	}
	if len(got) != 1500 {
		t.Fatalf("live children lost: want 1500, got %d", len(got))
	}
}

// ---------------------------------------------------------------------------
// Regression test: an object deleted remotely must
// be evicted from the directory cache by the next fresh slurp cycle that
// seals its directory, while live siblings survive.
// ---------------------------------------------------------------------------

type remoteDeleteBackend struct {
	TestBackend
	keys []string
}

func (b *remoteDeleteBackend) MultipartExpire(*MultipartExpireInput) (*MultipartExpireOutput, error) {
	return nil, nil
}

func (b *remoteDeleteBackend) ListBlobs(param *ListBlobsInput) (*ListBlobsOutput, error) {
	start := NilStr(param.StartAfter)
	var items []BlobItemOutput
	for _, key := range b.keys {
		if key > start {
			items = append(items, BlobItemOutput{Key: PString(key)})
		}
	}
	return &ListBlobsOutput{Items: items, IsTruncated: false}, nil
}

func TestRemoteDeleteEvictedOnNextFreshCycle(t *testing.T) {
	backend := &remoteDeleteBackend{keys: []string{"dags/a/alive.py", "dags/a/phantom.py"}}
	flags := cfg.DefaultFlags()
	flags.StatCacheTTL = time.Hour
	fs, err := newGoofys(context.Background(), "testbucket", flags,
		func(string, *cfg.FlagStorage) (StorageBackend, error) { return backend, nil })
	if err != nil {
		t.Fatalf("newGoofys: %v", err)
	}
	defer fs.Shutdown()

	root := fs.inodes[1]
	var notifications []interface{}
	fs.NotifyCallback = func(n []interface{}) {
		notifications = append(notifications, n...)
	}

	// Cycle 1: initial enumeration - both files enter the cache.
	calls := 0
	for !root.dir.listDone {
		_, err = root.listObjectsSlurp(root, "", true, true)
		if err != nil {
			t.Fatalf("cycle 1: %v", err)
		}
		calls++
		if calls > 10 {
			t.Fatal("too many list calls in cycle 1")
		}
	}

	cur := root
	cur.mu.Lock()
	dags := cur.findChildUnlocked("dags")
	cur.mu.Unlock()
	if dags == nil {
		t.Fatal("dags missing after cycle 1")
	}
	cur = dags
	cur.mu.Lock()
	a := cur.findChildUnlocked("a")
	cur.mu.Unlock()
	if a == nil {
		t.Fatal("a missing after cycle 1")
	}
	a.mu.Lock()
	phantom := a.findChildUnlocked("phantom.py")
	alive := a.findChildUnlocked("alive.py")
	if phantom == nil || alive == nil {
		a.mu.Unlock()
		t.Fatalf("cycle 1 children missing: phantom=%v alive=%v", phantom != nil, alive != nil)
	}
	attrBefore := phantom.AttrTime
	phantomID, aliveID := phantom.Id, alive.Id
	a.mu.Unlock()

	// External deletion (aws s3 sync): the key disappears from S3.
	backend.keys = []string{"dags/a/alive.py"}
	// Make cycle-time ordering unambiguous even on coarse clocks: cycle 2's
	// refreshStart must be later than the AttrTime values set in cycle 1.
	time.Sleep(20 * time.Millisecond)

	// Cycle 2: a fresh slurp cycle (startAfter == ""), as a periodic top-down
	// walk from the root does. The listing no longer contains phantom.py.
	_, err = root.listObjectsSlurp(root, "", true, true)
	if err != nil {
		t.Fatalf("cycle 2: %v", err)
	}

	a.mu.Lock()
	gotPhantom := a.findChildUnlocked("phantom.py")
	gotAlive := a.findChildUnlocked("alive.py")
	children := len(a.dir.Children)
	a.mu.Unlock()

	phantomDeletes, aliveDeletes := 0, 0
	for _, n := range notifications {
		if del, ok := n.(*fuseops.NotifyDelete); ok {
			switch del.Child {
			case phantomID:
				phantomDeletes++
			case aliveID:
				aliveDeletes++
			}
		}
	}
	t.Logf("children=%d alive=%v phantom=%v phantomDeletes=%d aliveDeletes=%d", children, gotAlive != nil, gotPhantom != nil, phantomDeletes, aliveDeletes)
	if gotPhantom != nil {
		t.Fatalf("phantom entry survived remote deletion (attrBefore=%v, children=%d)", attrBefore, children)
	}
	if gotAlive == nil {
		t.Fatal("live child alive.py was falsely evicted")
	}
	if gotAlive.Id != aliveID {
		t.Errorf("live child inode changed: was %d, now %d", aliveID, gotAlive.Id)
	}
	if phantomDeletes < 1 {
		t.Errorf("evicted phantom inode %d produced no NotifyDelete", phantomID)
	}
	if aliveDeletes != 0 {
		t.Errorf("false NotifyDelete for live inode %d", aliveID)
	}
	if children != 1 {
		t.Fatalf("unexpected children count: %d", children)
	}
}
