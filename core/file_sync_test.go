// Copyright 2026 Yandex LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package core

import (
	"errors"
	"runtime"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jacobsa/fuse/fuseops"
	"github.com/yandex-cloud/geesefs/core/cfg"
)

func TestSyncFileDoesNotMissFlushCompletion(t *testing.T) {
	oldMaxProcs := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(oldMaxProcs)

	fs := &Goofys{}
	fs.flusherCond = sync.NewCond(&fs.flusherMu)
	// A deleted inode with an active flush makes TryFlush a controlled no-op.
	inode := &Inode{
		fs:         fs,
		CacheState: ST_DELETED,
		IsFlushing: 1,
	}

	fs.flusherMu.Lock()
	syncDone := make(chan error, 1)
	go func() {
		syncDone <- inode.SyncFile()
	}()
	runtime.Gosched()

	// Keep SyncFile from registering its wait until flush completion changes the inode.
	stateChanged := make(chan struct{})
	allowWakeup := make(chan struct{})
	go func() {
		inode.mu.Lock()
		inode.CacheState = ST_CACHED
		inode.mu.Unlock()
		close(stateChanged)
		<-allowWakeup
		fs.WakeupFlusher()
	}()
	runtime.Gosched()

	stateChangedBeforeWait := false
	select {
	case <-stateChanged:
		stateChangedBeforeWait = true
	default:
	}
	// Model the flusher consuming the completion wakeup before SyncFile can observe it.
	fs.flusherCond.Broadcast()
	fs.flusherMu.Unlock()
	if !stateChangedBeforeWait {
		close(allowWakeup)
	}

	select {
	case err := <-syncDone:
		if stateChangedBeforeWait {
			close(allowWakeup)
		}
		if err != nil {
			t.Fatalf("SyncFile returned an error: %v", err)
		}
	case <-time.After(time.Second):
		if stateChangedBeforeWait {
			close(allowWakeup)
		}
		select {
		case <-syncDone:
		case <-time.After(time.Second):
		}
		t.Fatal("SyncFile missed the completed flush and kept waiting")
	}
}

type mockSyncBackend struct {
	TestBackend
	copyFn func(param *CopyBlobInput) (*CopyBlobOutput, error)
	delFn  func(param *DeleteBlobInput) (*DeleteBlobOutput, error)
}

func (m *mockSyncBackend) CopyBlob(param *CopyBlobInput) (*CopyBlobOutput, error) {
	if m.copyFn != nil {
		return m.copyFn(param)
	}
	return &CopyBlobOutput{}, nil
}

func (m *mockSyncBackend) DeleteBlob(param *DeleteBlobInput) (*DeleteBlobOutput, error) {
	if m.delFn != nil {
		return m.delFn(param)
	}
	return &DeleteBlobOutput{}, nil
}

func newTestSyncFS(cloud StorageBackend) *Goofys {
	flags := &cfg.FlagStorage{
		MaxParallelParts: 1,
	}
	fs := &Goofys{
		flags:           flags,
		inodes:          make(map[fuseops.InodeID]*Inode),
		inodesByTime:    make(map[int64]map[fuseops.InodeID]bool),
		inflightChanges: make(map[string]int),
		bufferPool:      &BufferPool{},
	}
	fs.flusherCond = sync.NewCond(&fs.flusherMu)
	root := NewInode(fs, nil, "")
	root.Id = fuseops.RootInodeID
	root.Attributes.Mode = 0o755
	root.dir = &DirInodeData{
		cloud:           cloud,
		DeletedChildren: make(map[string]*Inode),
	}
	fs.inodes[fuseops.RootInodeID] = root
	return fs
}

// #212 path 1: Goofys.SyncTree must return the first descendant SyncFile error
// rather than discarding it and reporting nil.
func TestSyncTreePropagatesSyncFileError(t *testing.T) {
	fs := newTestSyncFS(&mockSyncBackend{})
	root := fs.inodes[fuseops.RootInodeID]

	failed := NewInode(fs, root, "failed.txt")
	failed.Id = 2
	failed.CacheState = ST_MODIFIED
	failed.flushError = syscall.EACCES
	fs.inodes[failed.Id] = failed

	clean := NewInode(fs, root, "clean.txt")
	clean.Id = 3
	clean.CacheState = ST_CACHED
	fs.inodes[clean.Id] = clean

	err := fs.SyncTree(root)
	if !errors.Is(err, syscall.EACCES) {
		t.Fatalf("SyncTree() error = %v, want %v", err, syscall.EACCES)
	}
}

// #212 path 2: Inode.SyncFile must return flushError even after resetCache()
// transitions CacheState to ST_CACHED (<= ST_DEAD).
func TestSyncFileReturnsFlushErrorAfterResetCache(t *testing.T) {
	fs := newTestSyncFS(&mockSyncBackend{})
	root := fs.inodes[fuseops.RootInodeID]

	inode := NewInode(fs, root, "meta.txt")
	inode.Id = 2
	inode.recordFlushError(syscall.ENOENT)
	inode.resetCache() // sets CacheState = ST_CACHED (<= ST_DEAD)

	err := inode.SyncFile()
	if !errors.Is(err, syscall.ENOENT) {
		t.Fatalf("SyncFile() error = %v, want %v", err, syscall.ENOENT)
	}
}

// #212 path 3: Inode.sendRename must record flushError when COPY fails with
// ENOENT/ERANGE before resetCache, and clear flushError after a successful retry.
func TestSendRenameMissingSourceRecordsFlushErrorAndRetryClearsIt(t *testing.T) {
	t.Run("missing source records ENOENT before resetCache", func(t *testing.T) {
		copyErr := syscall.ENOENT
		cloud := &mockSyncBackend{
			copyFn: func(param *CopyBlobInput) (*CopyBlobOutput, error) {
				return nil, copyErr
			},
		}
		fs := newTestSyncFS(cloud)
		root := fs.inodes[fuseops.RootInodeID]

		inode := NewInode(fs, root, "dest.txt")
		inode.Id = 2
		inode.oldParent = root
		inode.oldName = "src.txt"
		inode.CacheState = ST_MODIFIED
		root.dir.Children = []*Inode{inode}
		fs.inodes[inode.Id] = inode

		inode.mu.Lock()
		inode.sendRename()
		inode.mu.Unlock()

		// Wait for async sendRename goroutine to finish.
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			inode.mu.Lock()
			flushing := inode.IsFlushing
			inode.mu.Unlock()
			if flushing == 0 {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}

		err := inode.SyncFile()
		if !errors.Is(err, syscall.ENOENT) {
			t.Fatalf("SyncFile() after missing-source rename = %v, want %v", err, syscall.ENOENT)
		}
	})

	t.Run("successful retry clears prior rename flushError", func(t *testing.T) {
		cloud := &mockSyncBackend{
			copyFn: func(param *CopyBlobInput) (*CopyBlobOutput, error) {
				return &CopyBlobOutput{}, nil
			},
			delFn: func(param *DeleteBlobInput) (*DeleteBlobOutput, error) {
				return &DeleteBlobOutput{}, nil
			},
		}
		fs := newTestSyncFS(cloud)
		root := fs.inodes[fuseops.RootInodeID]

		inode := NewInode(fs, root, "dest.txt")
		inode.Id = 2
		inode.oldParent = root
		inode.oldName = "src.txt"
		inode.CacheState = ST_MODIFIED
		inode.recordFlushError(syscall.EIO)
		root.dir.Children = []*Inode{inode}
		root.dir.DeletedChildren["src.txt"] = inode
		fs.inodes[inode.Id] = inode

		inode.mu.Lock()
		inode.sendRename()
		inode.mu.Unlock()

		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			inode.mu.Lock()
			flushing := inode.IsFlushing
			inode.mu.Unlock()
			if flushing == 0 {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}

		if err := inode.SyncFile(); err != nil {
			t.Fatalf("SyncFile() after successful rename retry = %v, want nil", err)
		}
	})
}
