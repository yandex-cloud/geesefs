//go:build !windows

// Regression cases for directory-cache eviction and refresh-cycle races in
// listObjectsSlurp()/listObjectsFlat() (yandex-cloud/geesefs PR #249).
// Run from the root of the repository:
// go test -count=1 -v -run '^TestReview' ./core
// No external backend, credentials, or mounted FUSE filesystem required.

package core

import (
	"context"
	"fmt"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/jacobsa/fuse/fuseops"
	"github.com/yandex-cloud/geesefs/core/cfg"
)

// Fake single-page backend for flat READDIR and overlapping slurp calls.
type reviewBackend struct {
	TestBackend
	keys      []string
	calls     atomic.Int32
	started   chan struct{}
	resume    chan struct{}
	onceStart sync.Once
}

func (b *reviewBackend) MultipartExpire(*MultipartExpireInput) (*MultipartExpireOutput, error) {
	return nil, nil
}

func (b *reviewBackend) ListBlobs(p *ListBlobsInput) (*ListBlobsOutput, error) {
	b.calls.Add(1)
	if b.started != nil && NilStr(p.StartAfter) == "d/" {
		b.onceStart.Do(func() { close(b.started) })
		<-b.resume
	}
	resp := &ListBlobsOutput{}
	for _, k := range b.keys {
		if strings.HasPrefix(k, NilStr(p.Prefix)) && k > NilStr(p.StartAfter) {
			resp.Items = append(resp.Items, BlobItemOutput{Key: PString(k)})
		}
	}
	return resp, nil
}

func reviewFS(t *testing.T, b *reviewBackend, ttl time.Duration) *Goofys {
	t.Helper()
	f := cfg.DefaultFlags()
	f.StatCacheTTL = ttl
	fs, err := newGoofys(context.Background(), "testbucket", f, func(string, *cfg.FlagStorage) (StorageBackend, error) { return b, nil })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(fs.Shutdown)
	return fs
}

func TestReviewZeroTTLListCount(t *testing.T) {
	b := &reviewBackend{}
	for i := 0; i < 100; i++ {
		b.keys = append(b.keys, fmt.Sprintf("file%03d", i))
	}
	fs := reviewFS(t, b, 0)
	f := NewGoofysFuse(fs)
	ctx := context.Background()
	op := &fuseops.OpenDirOp{Inode: fuseops.RootInodeID}
	if err := f.OpenDir(ctx, op); err != nil {
		t.Fatal(err)
	}
	defer f.ReleaseDirHandle(ctx, &fuseops.ReleaseDirHandleOp{Handle: op.Handle})
	rd := &fuseops.ReadDirOp{Inode: op.Inode, Handle: op.Handle, Plus: true, Dst: make([]byte, 128*1024)}
	if err := f.ReadDir(ctx, rd); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(rd.Dst[:rd.BytesRead]), "file099") {
		t.Fatal("incomplete directory")
	}
	firstCount := b.calls.Load()
	t.Logf("first walk: files=%d bytes=%d LISTs=%d", len(b.keys), rd.BytesRead, firstCount)
	if firstCount != 1 {
		t.Errorf("want one flat LIST in a single READDIRPLUS, got %d", firstCount)
	}

	// A second independent walk must issue a new LIST and observe the key
	// changes: at TTL 0 nothing may be served from a stale sealed cache.
	b.keys = append(b.keys, "file100")
	for i, k := range b.keys {
		if k == "file000" {
			b.keys = append(b.keys[:i], b.keys[i+1:]...)
			break
		}
	}
	op2 := &fuseops.OpenDirOp{Inode: fuseops.RootInodeID}
	if err := f.OpenDir(ctx, op2); err != nil {
		t.Fatal(err)
	}
	defer f.ReleaseDirHandle(ctx, &fuseops.ReleaseDirHandleOp{Handle: op2.Handle})
	rd2 := &fuseops.ReadDirOp{Inode: op2.Inode, Handle: op2.Handle, Plus: true, Dst: make([]byte, 128*1024)}
	if err := f.ReadDir(ctx, rd2); err != nil {
		t.Fatal(err)
	}
	out2 := string(rd2.Dst[:rd2.BytesRead])
	if !strings.Contains(out2, "file100") {
		t.Error("second walk missed the newly added key file100")
	}
	if strings.Contains(out2, "file000") {
		t.Error("second walk still lists the removed key file000")
	}
	secondCount := b.calls.Load()
	t.Logf("second walk: LISTs=%d (was %d) bytes=%d", secondCount, firstCount, rd2.BytesRead)
	if secondCount != firstCount+1 {
		t.Errorf("second walk issued %d LISTs, want exactly %d (no amplification, no stale cache)", secondCount, firstCount+1)
	}
}

// A parent LIST touches d/live before a direct refresh of d begins. Delay
// the parent at z, before sealDir(d), and hold the direct LIST in flight.
// Both requests see exactly the same live keys, no writes or deletions.
func TestReviewOverlap(t *testing.T) {
	b := &reviewBackend{keys: []string{"d/live", "z"}, started: make(chan struct{}), resume: make(chan struct{})}
	const ttl = 10 * time.Millisecond
	fs := reviewFS(t, b, ttl)
	root := fs.inodes[fuseops.RootInodeID]
	if _, err := root.listObjectsSlurp(root, "", true, true); err != nil {
		t.Fatal(err)
	}
	d := root.findChild("d")
	z := root.findChild("z")
	live := d.findChild("live")
	originalID := live.Id
	old := live.AttrTime
	// Let a preloaded directory expire without reading it to EOF.
	time.Sleep(2 * ttl)
	var deletes atomic.Int32
	fs.NotifyCallback = func(ns []interface{}) {
		for _, n := range ns {
			if del, ok := n.(*fuseops.NotifyDelete); ok && del.Child == originalID {
				deletes.Add(1)
			}
		}
	}
	dh := d.OpenDir()
	defer dh.CloseDir()
	z.mu.Lock()
	parentDone := make(chan error, 1)
	go func() { _, err := root.listObjectsSlurp(root, "", true, true); parentDone <- err }()
	deadline := time.Now().Add(time.Second * 3)
	for {
		live.mu.Lock()
		changed := live.AttrTime.After(old)
		live.mu.Unlock()
		if changed {
			break
		}
		if time.Now().After(deadline) {
			z.mu.Unlock()
			close(b.resume)
			t.Fatal("timed out waiting for d/live")
		}
		runtime.Gosched()
	}
	childDone := make(chan error, 1)
	go func() {
		dh.mu.Lock()
		defer dh.mu.Unlock()
		dh.Seek(2)
		_, err := dh.ReadDir()
		childDone <- err
	}()
	select {
	case <-b.started:
	case <-time.After(3 * time.Second):
		z.mu.Unlock()
		close(b.resume)
		t.Fatal("timed out waiting for direct LIST")
	}
	z.mu.Unlock()
	err := <-parentDone
	interim := d.findChild("live")
	close(b.resume)
	childErr := <-childDone
	final := d.findChild("live")
	if err != nil || childErr != nil || final == nil {
		t.Fatalf("parent=%v child=%v final=%v", err, childErr, final != nil)
	}
	t.Logf("present during overlap=%v deletes=%d original inode=%d final inode=%d", interim != nil, deletes.Load(), originalID, final.Id)
	if interim == nil || final.Id != originalID || deletes.Load() != 0 {
		t.Errorf("evicted a live key present in every LIST")
	}
}

// The unmodified PR passes this control. Restoring the old listDone guard
// alone can skip the flat fallback after a truncated slurp. The slurp
// response is limited to one key; the flat response has both keys.
type reviewGrowthBackend struct {
	reviewBackend
	grown bool
	flat  int
}

func (b *reviewGrowthBackend) ListBlobs(p *ListBlobsInput) (*ListBlobsOutput, error) {
	if NilStr(p.Delimiter) == "/" {
		b.flat++
	}
	r := &ListBlobsOutput{}
	for _, k := range []string{"d/a", "d/b"} {
		if k == "d/b" && !b.grown {
			continue
		}
		if strings.HasPrefix(k, NilStr(p.Prefix)) && k > NilStr(p.StartAfter) {
			if len(r.Items) == 1 && NilStr(p.Delimiter) == "" {
				r.IsTruncated = true
				break
			}
			r.Items = append(r.Items, BlobItemOutput{Key: PString(k)})
		}
	}
	return r, nil
}

func TestReviewGrowth(t *testing.T) {
	b := &reviewGrowthBackend{}
	f := cfg.DefaultFlags()
	f.StatCacheTTL = 10 * time.Millisecond
	fs, err := newGoofys(context.Background(), "testbucket", f, func(string, *cfg.FlagStorage) (StorageBackend, error) { return b, nil })
	if err != nil {
		t.Fatal(err)
	}
	defer fs.Shutdown()
	root := fs.inodes[fuseops.RootInodeID]
	if _, err := root.listObjectsSlurp(root, "", true, true); err != nil {
		t.Fatal(err)
	}
	d := root.findChild("d")
	b.grown = true
	time.Sleep(2 * f.StatCacheTTL)
	dh := d.OpenDir()
	defer dh.CloseDir()
	dh.mu.Lock()
	defer dh.mu.Unlock()
	dh.Seek(2)
	names := []string{}
	for i := 0; i < 5; i++ {
		e, err := dh.ReadDir()
		if err != nil {
			t.Fatal(err)
		}
		if e == nil {
			break
		}
		dh.Next(e.Name)
		names = append(names, e.Name)
	}
	t.Logf("first read after growth %v flat=%d", names, b.flat)
	if strings.Join(names, ",") != "a,b" {
		t.Error("missed an entry on truncated slurp")
	}
	if b.flat != 1 {
		t.Errorf("expected the truncated slurp to fall back to exactly one flat LIST, got %d", b.flat)
	}
}

// Two concurrent readers of the same directory (TTL=0): reader A's flat LIST
// is in flight when an object appears externally and a concurrent LookUp
// confirms it (A's LIST snapshot legitimately predates the appearance); then
// reader B claims a newer refresh cycle while its own LIST is still in flight.
// When A's LIST returns, A must not evict under B's unbacked in-flight
// boundary. B's LIST is issued after the appearance and (strong-consistency
// backend) contains the object, so it must survive both cycles with its
// original inode and zero NotifyDelete. Fails on pre-fix revisions: A seals
// under B's newer boundary and drops the live object.
type flatOverlapBackend struct {
	TestBackend
	aStarted  chan struct{}
	aResume   chan struct{}
	bStarted  chan struct{}
	bResume   chan struct{}
	stage     int32 // 1=seed, 2=flat A/B
	flatCalls atomic.Int32
	onceA     sync.Once
	onceB     sync.Once
}

func (b *flatOverlapBackend) MultipartExpire(*MultipartExpireInput) (*MultipartExpireOutput, error) {
	return nil, nil
}

func (b *flatOverlapBackend) ListBlobs(p *ListBlobsInput) (*ListBlobsOutput, error) {
	resp := &ListBlobsOutput{}
	add := func(k string) { resp.Items = append(resp.Items, BlobItemOutput{Key: PString(k)}) }
	if atomic.LoadInt32(&b.stage) == 1 {
		// Seed: the root slurp sees d/keep and z. d/live does not exist yet.
		for _, k := range []string{"d/keep", "z"} {
			if strings.HasPrefix(k, NilStr(p.Prefix)) && k > NilStr(p.StartAfter) {
				add(k)
			}
		}
		return resp, nil
	}
	// Flat listings of d/: A's snapshot predates the external appearance of
	// d/live (confirmed by the LookUp below), so it legitimately omits it.
	// B's LIST is issued after that appearance and contains it.
	n := b.flatCalls.Add(1)
	if n == 1 {
		b.onceA.Do(func() { close(b.aStarted) })
		<-b.aResume
		add("d/keep")
	} else {
		b.onceB.Do(func() { close(b.bStarted) })
		<-b.bResume
		add("d/keep")
		add("d/live")
	}
	return resp, nil
}

func TestReviewFlatOverlapNewerClaim(t *testing.T) {
	b := &flatOverlapBackend{
		TestBackend: TestBackend{HeadBlobFunc: func(*HeadBlobInput) (*HeadBlobOutput, error) {
			return &HeadBlobOutput{BlobItemOutput: BlobItemOutput{Key: PString("d/live")}}, nil
		}},
		stage:    1,
		aStarted: make(chan struct{}),
		aResume:  make(chan struct{}),
		bStarted: make(chan struct{}),
		bResume:  make(chan struct{}),
	}
	f := cfg.DefaultFlags()
	f.StatCacheTTL = 0
	f.ExplicitDir = true
	f.NoDirObject = true
	fs, err := newGoofys(context.Background(), "testbucket", f, func(string, *cfg.FlagStorage) (StorageBackend, error) { return b, nil })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(fs.Shutdown)
	root := fs.inodes[fuseops.RootInodeID]

	if _, err := root.listObjectsSlurp(root, "", true, true); err != nil {
		t.Fatal(err)
	}
	d := root.findChild("d")
	if d == nil || d.findChild("keep") == nil {
		t.Fatal("seed: d/keep missing")
	}

	var deletes atomic.Int32
	fs.NotifyCallback = func(ns []interface{}) {
		for _, n := range ns {
			if _, ok := n.(*fuseops.NotifyDelete); ok {
				deletes.Add(1)
			}
		}
	}

	atomic.StoreInt32(&b.stage, 2)
	// Start from an unsealed, expired state so both readers run a full
	// refresh cycle (listObjectsFlat) for d.
	d.mu.Lock()
	d.dir.listDone = false
	d.dir.listMarker = ""
	d.dir.lastFromCloud = nil
	d.dir.Gaps = nil
	d.dir.DirTime = time.Time{}
	d.mu.Unlock()

	dhA := d.OpenDir()
	defer dhA.CloseDir()
	doneA := make(chan error, 1)
	go func() {
		dhA.mu.Lock()
		defer dhA.mu.Unlock()
		dhA.Seek(2)
		_, err := dhA.ReadDir()
		doneA <- err
	}()
	select {
	case <-b.aStarted:
	case <-time.After(3 * time.Second):
		close(b.aResume)
		close(b.bResume)
		t.Fatal("timed out waiting for flat LIST A")
	}

	// The object appears externally; the concurrent LookUp confirms it and
	// touches its AttrTime after A's LIST snapshot.
	looked, err := d.LookUp("live", false)
	if err != nil {
		t.Fatal(err)
	}
	if looked == nil {
		t.Fatal("LookUp did not confirm d/live")
	}
	originalID := looked.Id

	dhB := d.OpenDir()
	defer dhB.CloseDir()
	doneB := make(chan error, 1)
	go func() {
		dhB.mu.Lock()
		defer dhB.mu.Unlock()
		dhB.Seek(2)
		_, err := dhB.ReadDir()
		doneB <- err
	}()
	select {
	case <-b.bStarted:
	case <-time.After(3 * time.Second):
		close(b.aResume)
		close(b.bResume)
		t.Fatal("timed out waiting for flat LIST B")
	}

	close(b.aResume)
	if err := <-doneA; err != nil {
		t.Fatal(err)
	}
	t.Logf("after A: live=%v deletes=%d", d.findChild("live") != nil, deletes.Load())

	close(b.bResume)
	if err := <-doneB; err != nil {
		t.Fatal(err)
	}
	final := d.findChild("live")
	t.Logf("after B: live=%v inode_stable=%v deletes=%d", final != nil, final != nil && final.Id == originalID, deletes.Load())
	if final == nil || final.Id != originalID {
		t.Errorf("live child lost or churned by the overlapping flat cycles (deletes=%d)", deletes.Load())
	}
	if deletes.Load() != 0 {
		t.Errorf("false NotifyDelete(s) during the overlap: %d", deletes.Load())
	}
}

// paginationRaceBackend models two concurrent flat-listing cycles of the same
// directory (TTL=0):
//   - call #1 (first arrival) returns a COMPLETE listing of [d/keep] and
//     blocks until released;
//   - call #2 returns a TRUNCATED first page [d/keep] (setting
//     listMarker="d/keep") and blocks until released;
//   - call #3 (StartAfter="d/keep") returns the final page [d/next] without
//     blocking.
//
// The test controls which caller gets which call by start order and which
// resumes first, fixing the interleaving.
type paginationRaceBackend struct {
	TestBackend
	aStarted chan struct{}
	aResume  chan struct{}
	bStarted chan struct{}
	bResume  chan struct{}
	stage    int32 // 1=seed, 2=race
	calls    atomic.Int32
	onceA    sync.Once
	onceB    sync.Once
}

func (b *paginationRaceBackend) MultipartExpire(*MultipartExpireInput) (*MultipartExpireOutput, error) {
	return nil, nil
}

func (b *paginationRaceBackend) ListBlobs(p *ListBlobsInput) (*ListBlobsOutput, error) {
	resp := &ListBlobsOutput{}
	add := func(k string) { resp.Items = append(resp.Items, BlobItemOutput{Key: PString(k)}) }
	if atomic.LoadInt32(&b.stage) == 1 {
		if strings.HasPrefix("d/keep", NilStr(p.Prefix)) && "d/keep" > NilStr(p.StartAfter) {
			add("d/keep")
		}
		return resp, nil
	}
	if NilStr(p.StartAfter) == "d/keep" {
		// Final page of the newer cycle's continuation; no blocking.
		add("d/next")
		return resp, nil
	}
	n := b.calls.Add(1)
	if n == 1 {
		b.onceA.Do(func() { close(b.aStarted) })
		<-b.aResume
		add("d/keep") // complete listing
		return resp, nil
	}
	b.onceB.Do(func() { close(b.bStarted) })
	<-b.bResume
	resp.IsTruncated = true // first page only
	add("d/keep")
	return resp, nil
}

// An older flat-listing cycle whose LIST completed after a newer cycle claimed
// the directory must not mutate the shared pagination state
// (listMarker/lastFromCloud/listDone) owned by the newer cycle: sealing there
// truncates the newer pagination and can end the current readdir pass early
// (premature EOF, missing entries). Both interleaving orders are covered.
// Fails on pre-v4 revisions: the older cycle seals the directory (resetting
// listMarker and setting listDone) while the newer cycle is mid-pagination.
func TestReviewFlatOlderCycleDoesNotCorruptNewerPagination(t *testing.T) {
	newFixture := func(t *testing.T) (*paginationRaceBackend, *Inode, *atomic.Int32) {
		t.Helper()
		b := &paginationRaceBackend{
			aStarted: make(chan struct{}),
			aResume:  make(chan struct{}),
			bStarted: make(chan struct{}),
			bResume:  make(chan struct{}),
			stage:    1,
		}
		f := cfg.DefaultFlags()
		f.StatCacheTTL = 0
		f.ExplicitDir = true
		f.NoDirObject = true
		fs, err := newGoofys(context.Background(), "testbucket", f, func(string, *cfg.FlagStorage) (StorageBackend, error) { return b, nil })
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(fs.Shutdown)
		root := fs.inodes[fuseops.RootInodeID]
		if _, err := root.listObjectsSlurp(root, "", true, true); err != nil {
			t.Fatal(err)
		}
		d := root.findChild("d")
		if d == nil || d.findChild("keep") == nil {
			t.Fatal("seed: d/keep missing")
		}
		var deletes atomic.Int32
		fs.NotifyCallback = func(ns []interface{}) {
			for _, n := range ns {
				if _, ok := n.(*fuseops.NotifyDelete); ok {
					deletes.Add(1)
				}
			}
		}
		atomic.StoreInt32(&b.stage, 2)
		// Start from an unsealed, expired state so both readers run a full
		// refresh cycle (listObjectsFlat) for d.
		d.mu.Lock()
		d.dir.listDone = false
		d.dir.listMarker = ""
		d.dir.lastFromCloud = nil
		d.dir.Gaps = nil
		d.dir.DirTime = time.Time{}
		d.mu.Unlock()
		return b, d, &deletes
	}

	dirState := func(t *testing.T, d *Inode) (listMarker string, listDone bool, names []string) {
		t.Helper()
		d.mu.Lock()
		defer d.mu.Unlock()
		names = make([]string, 0, len(d.dir.Children))
		for _, c := range d.dir.Children {
			names = append(names, c.Name)
		}
		sort.Strings(names)
		return d.dir.listMarker, d.dir.listDone, names
	}

	startReader := func(d *Inode) (*DirHandle, chan error) {
		dh := d.OpenDir()
		done := make(chan error, 1)
		go func() {
			dh.mu.Lock()
			defer dh.mu.Unlock()
			dh.Seek(2)
			_, err := dh.ReadDir()
			done <- err
		}()
		return dh, done
	}

	waitCh := func(t *testing.T, ch chan struct{}, what string, cleanup func()) {
		t.Helper()
		select {
		case <-ch:
		case <-time.After(3 * time.Second):
			cleanup()
			t.Fatalf("timed out waiting for %s", what)
		}
	}

	continueNewerCycle := func(t *testing.T, dhB *DirHandle) {
		t.Helper()
		dhB.mu.Lock()
		_, err := dhB.ReadDir()
		dhB.mu.Unlock()
		if err != nil {
			t.Fatalf("newer cycle continuation: %v", err)
		}
	}

	t.Run("newer_page_before_older_completion", func(t *testing.T) {
		b, d, deletes := newFixture(t)
		dhA, doneA := startReader(d)
		defer dhA.CloseDir()
		waitCh(t, b.aStarted, "flat LIST A", func() { close(b.aResume); close(b.bResume) })
		dhB, doneB := startReader(d)
		defer dhB.CloseDir()
		waitCh(t, b.bStarted, "flat LIST B", func() { close(b.aResume) })

		close(b.bResume) // the newer cycle's truncated first page lands
		if err := <-doneB; err != nil {
			t.Fatal(err)
		}
		marker, doneFlag, _ := dirState(t, d)
		if marker != "d/keep" || doneFlag {
			t.Fatalf("after newer truncated page: listMarker=%q listDone=%v, want %q false", marker, doneFlag, "d/keep")
		}

		close(b.aResume) // the older complete listing lands; it must not seal
		if err := <-doneA; err != nil {
			t.Fatal(err)
		}
		marker, doneFlag, _ = dirState(t, d)
		if marker != "d/keep" || doneFlag {
			t.Errorf("older cycle corrupted newer pagination: listMarker=%q listDone=%v, want %q false", marker, doneFlag, "d/keep")
		}

		continueNewerCycle(t, dhB)
		marker, doneFlag, names := dirState(t, d)
		if strings.Join(names, ",") != "keep,next" || !doneFlag || marker != "" {
			t.Errorf("final state: children=%v listMarker=%q listDone=%v, want [keep next] \"\" true", names, marker, doneFlag)
		}
		if deletes.Load() != 0 {
			t.Errorf("false NotifyDelete(s): %d", deletes.Load())
		}
	})

	t.Run("older_completion_before_newer_page", func(t *testing.T) {
		b, d, deletes := newFixture(t)
		dhA, doneA := startReader(d)
		defer dhA.CloseDir()
		waitCh(t, b.aStarted, "flat LIST A", func() { close(b.aResume); close(b.bResume) })
		dhB, doneB := startReader(d)
		defer dhB.CloseDir()
		waitCh(t, b.bStarted, "flat LIST B", func() { close(b.aResume) })

		close(b.aResume) // the older complete listing lands; B already claimed
		if err := <-doneA; err != nil {
			t.Fatal(err)
		}
		marker, doneFlag, _ := dirState(t, d)
		if marker != "" || doneFlag {
			t.Errorf("older cycle mutated state before the newer page: listMarker=%q listDone=%v, want \"\" false", marker, doneFlag)
		}

		close(b.bResume) // the newer truncated page lands
		if err := <-doneB; err != nil {
			t.Fatal(err)
		}
		marker, doneFlag, _ = dirState(t, d)
		if marker != "d/keep" || doneFlag {
			t.Fatalf("after newer truncated page: listMarker=%q listDone=%v, want %q false", marker, doneFlag, "d/keep")
		}

		continueNewerCycle(t, dhB)
		marker, doneFlag, names := dirState(t, d)
		if strings.Join(names, ",") != "keep,next" || !doneFlag || marker != "" {
			t.Errorf("final state: children=%v listMarker=%q listDone=%v, want [keep next] \"\" true", names, marker, doneFlag)
		}
		if deletes.Load() != 0 {
			t.Errorf("false NotifyDelete(s): %d", deletes.Load())
		}
	})
}

// staleRevivalBackend: the older cycle's LIST snapshot still contains a
// remotely deleted key; the newer cycle's LIST does not. The older response
// must not be applied after the newer cycle claimed the directory: applying
// it re-touches the deleted child past the newer boundary, defeating the
// newer cycle's eviction.
type staleRevivalBackend struct {
	TestBackend
	aStarted chan struct{}
	aResume  chan struct{}
	bStarted chan struct{}
	bResume  chan struct{}
	stage    int32
	calls    atomic.Int32
	onceA    sync.Once
	onceB    sync.Once
}

func (b *staleRevivalBackend) MultipartExpire(*MultipartExpireInput) (*MultipartExpireOutput, error) {
	return nil, nil
}

func (b *staleRevivalBackend) ListBlobs(p *ListBlobsInput) (*ListBlobsOutput, error) {
	resp := &ListBlobsOutput{}
	add := func(k string) { resp.Items = append(resp.Items, BlobItemOutput{Key: PString(k)}) }
	if atomic.LoadInt32(&b.stage) == 1 {
		add("d/keep")
		add("d/phantom")
		add("z")
		return resp, nil
	}
	n := b.calls.Add(1)
	if n == 1 {
		b.onceA.Do(func() { close(b.aStarted) })
		<-b.aResume
		// Older snapshot still contains the remotely deleted key.
		add("d/keep")
		add("d/phantom")
		return resp, nil
	}
	b.onceB.Do(func() { close(b.bStarted) })
	<-b.bResume
	// Newer snapshot no longer contains it.
	add("d/keep")
	return resp, nil
}

func TestReviewStaleOlderListingDoesNotReviveDeletedKey(t *testing.T) {
	b := &staleRevivalBackend{
		aStarted: make(chan struct{}),
		aResume:  make(chan struct{}),
		bStarted: make(chan struct{}),
		bResume:  make(chan struct{}),
		stage:    1,
	}
	f := cfg.DefaultFlags()
	f.StatCacheTTL = 0
	fs, err := newGoofys(context.Background(), "testbucket", f, func(string, *cfg.FlagStorage) (StorageBackend, error) { return b, nil })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(fs.Shutdown)
	root := fs.inodes[fuseops.RootInodeID]
	if _, err := root.listObjectsSlurp(root, "", true, true); err != nil {
		t.Fatal(err)
	}
	d := root.findChild("d")
	if d == nil || d.findChild("phantom") == nil {
		t.Fatal("seed: d/phantom missing")
	}
	var deletes atomic.Int32
	fs.NotifyCallback = func(ns []interface{}) {
		for _, n := range ns {
			if _, ok := n.(*fuseops.NotifyDelete); ok {
				deletes.Add(1)
			}
		}
	}
	atomic.StoreInt32(&b.stage, 2)
	d.mu.Lock()
	d.dir.listDone = false
	d.dir.listMarker = ""
	d.dir.lastFromCloud = nil
	d.dir.Gaps = nil
	d.dir.DirTime = time.Time{}
	d.mu.Unlock()

	dhA := d.OpenDir()
	defer dhA.CloseDir()
	doneA := make(chan error, 1)
	go func() {
		dhA.mu.Lock()
		defer dhA.mu.Unlock()
		dhA.Seek(2)
		_, err := dhA.ReadDir()
		doneA <- err
	}()
	select {
	case <-b.aStarted:
	case <-time.After(3 * time.Second):
		close(b.aResume)
		close(b.bResume)
		t.Fatal("timed out waiting for older flat LIST A")
	}
	dhB := d.OpenDir()
	defer dhB.CloseDir()
	doneB := make(chan error, 1)
	go func() {
		dhB.mu.Lock()
		defer dhB.mu.Unlock()
		dhB.Seek(2)
		_, err := dhB.ReadDir()
		doneB <- err
	}()
	select {
	case <-b.bStarted:
	case <-time.After(3 * time.Second):
		close(b.aResume)
		t.Fatal("timed out waiting for newer flat LIST B")
	}

	close(b.aResume) // the older listing arrives first; it must be superseded
	if err := <-doneA; err != nil {
		t.Fatal(err)
	}
	close(b.bResume)
	if err := <-doneB; err != nil {
		t.Fatal(err)
	}

	d.mu.Lock()
	phantom := d.findChildUnlocked("phantom")
	d.mu.Unlock()
	t.Logf("after newer B seal: phantom=%v deletes=%d", phantom != nil, deletes.Load())
	if phantom != nil {
		t.Error("older stale listing re-touched the deleted key: the newer complete LIST did not evict it")
	}
	if deletes.Load() == 0 {
		t.Error("no NotifyDelete for the remotely deleted key")
	}
}

// markerHijackBackend: the older cycle's truncated page is [d/other], the
// newer cycle's truncated page is [d/keep]. The newer page lands first
// (listMarker="d/keep"); the older stale truncated response must not move the
// marker or touch any other state.
type markerHijackBackend struct {
	TestBackend
	aStarted chan struct{}
	aResume  chan struct{}
	bStarted chan struct{}
	bResume  chan struct{}
	stage    int32
	calls    atomic.Int32
	onceA    sync.Once
	onceB    sync.Once
}

func (b *markerHijackBackend) MultipartExpire(*MultipartExpireInput) (*MultipartExpireOutput, error) {
	return nil, nil
}

func (b *markerHijackBackend) ListBlobs(p *ListBlobsInput) (*ListBlobsOutput, error) {
	resp := &ListBlobsOutput{}
	add := func(k string) { resp.Items = append(resp.Items, BlobItemOutput{Key: PString(k)}) }
	if atomic.LoadInt32(&b.stage) == 1 {
		add("d/keep")
		add("d/other")
		add("z")
		return resp, nil
	}
	n := b.calls.Add(1)
	if n == 1 {
		b.onceA.Do(func() { close(b.aStarted) })
		<-b.aResume
		add("d/other") // older cycle's stale truncated page
		resp.IsTruncated = true
		return resp, nil
	}
	b.onceB.Do(func() { close(b.bStarted) })
	<-b.bResume
	add("d/keep") // newer cycle's first page
	resp.IsTruncated = true
	return resp, nil
}

func TestReviewOlderTruncatedPageDoesNotMoveNewerListMarker(t *testing.T) {
	b := &markerHijackBackend{
		aStarted: make(chan struct{}),
		aResume:  make(chan struct{}),
		bStarted: make(chan struct{}),
		bResume:  make(chan struct{}),
		stage:    1,
	}
	f := cfg.DefaultFlags()
	f.StatCacheTTL = 0
	fs, err := newGoofys(context.Background(), "testbucket", f, func(string, *cfg.FlagStorage) (StorageBackend, error) { return b, nil })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(fs.Shutdown)
	root := fs.inodes[fuseops.RootInodeID]
	if _, err := root.listObjectsSlurp(root, "", true, true); err != nil {
		t.Fatal(err)
	}
	d := root.findChild("d")
	if d == nil || d.findChild("other") == nil {
		t.Fatal("seed: d/other missing")
	}
	atomic.StoreInt32(&b.stage, 2)
	d.mu.Lock()
	d.dir.listDone = false
	d.dir.listMarker = ""
	d.dir.lastFromCloud = nil
	d.dir.Gaps = nil
	d.dir.DirTime = time.Time{}
	d.mu.Unlock()

	dhA := d.OpenDir()
	defer dhA.CloseDir()
	doneA := make(chan error, 1)
	go func() {
		dhA.mu.Lock()
		defer dhA.mu.Unlock()
		dhA.Seek(2)
		_, err := dhA.ReadDir()
		doneA <- err
	}()
	select {
	case <-b.aStarted:
	case <-time.After(3 * time.Second):
		close(b.aResume)
		close(b.bResume)
		t.Fatal("timed out waiting for older flat LIST A")
	}
	dhB := d.OpenDir()
	defer dhB.CloseDir()
	doneB := make(chan error, 1)
	go func() {
		dhB.mu.Lock()
		defer dhB.mu.Unlock()
		dhB.Seek(2)
		_, err := dhB.ReadDir()
		doneB <- err
	}()
	select {
	case <-b.bStarted:
	case <-time.After(3 * time.Second):
		close(b.aResume)
		t.Fatal("timed out waiting for newer flat LIST B")
	}

	close(b.bResume) // the newer truncated page lands first
	if err := <-doneB; err != nil {
		t.Fatal(err)
	}
	d.mu.Lock()
	marker := d.dir.listMarker
	listDoneFlag := d.dir.listDone
	d.mu.Unlock()
	if marker != "d/keep" || listDoneFlag {
		t.Fatalf("after newer truncated page: listMarker=%q listDone=%v, want %q false", marker, listDoneFlag, "d/keep")
	}

	close(b.aResume) // the older stale truncated page lands; must not be applied
	if err := <-doneA; err != nil {
		t.Fatal(err)
	}
	d.mu.Lock()
	marker = d.dir.listMarker
	listDoneFlag = d.dir.listDone
	d.mu.Unlock()
	if marker != "d/keep" {
		t.Errorf("older cycle moved the newer cycle's listMarker: got %q, want %q", marker, "d/keep")
	}
	if listDoneFlag {
		t.Error("older cycle set listDone while the newer cycle is mid-pagination")
	}
}

// failedCycleBackend: the older cycle's truncated page is [d/a]; the newer
// cycle's LIST fails with a non-retryable error. The older cycle must be
// superseded (writing no listMarker), so a later pass re-lists from the
// beginning and completes the directory.
type failedCycleBackend struct {
	TestBackend
	aStarted    chan struct{}
	aResume     chan struct{}
	stage       int32
	calls       atomic.Int32
	onceA       sync.Once
	mu          sync.Mutex
	startAfters []string
}

func (b *failedCycleBackend) MultipartExpire(*MultipartExpireInput) (*MultipartExpireOutput, error) {
	return nil, nil
}

func (b *failedCycleBackend) ListBlobs(p *ListBlobsInput) (*ListBlobsOutput, error) {
	resp := &ListBlobsOutput{}
	add := func(k string) { resp.Items = append(resp.Items, BlobItemOutput{Key: PString(k)}) }
	if atomic.LoadInt32(&b.stage) == 1 {
		add("d/a")
		add("d/keep")
		add("z")
		return resp, nil
	}
	b.mu.Lock()
	b.startAfters = append(b.startAfters, NilStr(p.StartAfter))
	b.mu.Unlock()
	n := b.calls.Add(1)
	if n == 1 {
		b.onceA.Do(func() { close(b.aStarted) })
		<-b.aResume
		add("d/a") // older cycle's stale truncated page
		resp.IsTruncated = true
		return resp, nil
	}
	if n == 2 {
		// The newer cycle's LIST fails (non-retryable).
		return nil, syscall.ENOENT
	}
	// A later pass lists the full directory.
	add("d/a")
	add("d/keep")
	return resp, nil
}

func TestReviewFailedNewerCycleSelfHealsWithoutOlderMarker(t *testing.T) {
	b := &failedCycleBackend{
		aStarted: make(chan struct{}),
		aResume:  make(chan struct{}),
		stage:    1,
	}
	f := cfg.DefaultFlags()
	f.StatCacheTTL = 0
	fs, err := newGoofys(context.Background(), "testbucket", f, func(string, *cfg.FlagStorage) (StorageBackend, error) { return b, nil })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(fs.Shutdown)
	root := fs.inodes[fuseops.RootInodeID]
	if _, err := root.listObjectsSlurp(root, "", true, true); err != nil {
		t.Fatal(err)
	}
	d := root.findChild("d")
	if d == nil || d.findChild("a") == nil {
		t.Fatal("seed: d/a missing")
	}
	var deletes atomic.Int32
	fs.NotifyCallback = func(ns []interface{}) {
		for _, n := range ns {
			if _, ok := n.(*fuseops.NotifyDelete); ok {
				deletes.Add(1)
			}
		}
	}
	atomic.StoreInt32(&b.stage, 2)
	d.mu.Lock()
	d.dir.listDone = false
	d.dir.listMarker = ""
	d.dir.lastFromCloud = nil
	d.dir.Gaps = nil
	d.dir.DirTime = time.Time{}
	d.mu.Unlock()

	dhA := d.OpenDir()
	defer dhA.CloseDir()
	doneA := make(chan error, 1)
	go func() {
		dhA.mu.Lock()
		defer dhA.mu.Unlock()
		dhA.Seek(2)
		_, err := dhA.ReadDir()
		doneA <- err
	}()
	select {
	case <-b.aStarted:
	case <-time.After(3 * time.Second):
		close(b.aResume)
		t.Fatal("timed out waiting for older flat LIST A")
	}

	dhB := d.OpenDir()
	defer dhB.CloseDir()
	doneB := make(chan error, 1)
	go func() {
		dhB.mu.Lock()
		defer dhB.mu.Unlock()
		dhB.Seek(2)
		_, err := dhB.ReadDir()
		doneB <- err
	}()
	select {
	case err := <-doneB:
		if err == nil {
			t.Fatal("expected the newer cycle's LIST to fail")
		}
	case <-time.After(3 * time.Second):
		close(b.aResume)
		t.Fatal("timed out waiting for the newer cycle failure")
	}

	close(b.aResume) // release A; it must be superseded without writing state
	if err := <-doneA; err != nil {
		t.Fatal(err)
	}
	d.mu.Lock()
	marker := d.dir.listMarker
	d.mu.Unlock()
	if marker != "" {
		t.Errorf("older cycle wrote listMarker=%q after being superseded", marker)
	}

	// A later pass must re-list from the beginning and complete.
	dhC := d.OpenDir()
	defer dhC.CloseDir()
	dhC.mu.Lock()
	dhC.Seek(2)
	_, err = dhC.ReadDir()
	dhC.mu.Unlock()
	if err != nil {
		t.Fatalf("later pass: %v", err)
	}
	d.mu.Lock()
	listDoneFlag := d.dir.listDone
	marker = d.dir.listMarker
	names := make([]string, 0, len(d.dir.Children))
	for _, c := range d.dir.Children {
		names = append(names, c.Name)
	}
	d.mu.Unlock()
	sort.Strings(names)
	if strings.Join(names, ",") != "a,keep" || !listDoneFlag || marker != "" {
		t.Errorf("later pass final state: children=%v listMarker=%q listDone=%v, want [a keep] \"\" true", names, marker, listDoneFlag)
	}
	b.mu.Lock()
	afters := append([]string(nil), b.startAfters...)
	b.mu.Unlock()
	if len(afters) != 3 || afters[0] != "" || afters[1] != "" || afters[2] != "" {
		t.Errorf("LIST StartAfter sequence = %q, want three empty strings (a later pass must not continue from an older cycle's marker)", afters)
	}
	if deletes.Load() != 0 {
		t.Errorf("false NotifyDelete(s): %d", deletes.Load())
	}
}
