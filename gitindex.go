package main

// Sharing .git with the git CLI.
//
// The app next to the sidecar may run git on the same repository (Rill
// Developer's UI runs `git status`, a human may run anything). The CLI writes
// the index the safe way: take .git/index.lock (O_EXCL), write the new index
// into it, rename it over .git/index. go-git v6 writes .git/index in place
// (truncate, then write) and ignores the lock, which allows two failures:
//
//   - a CLI reading the index while go-git writes it sees a short file
//     ("index file smaller than expected") and fails that command;
//   - a CLI that refreshed the old index renames it over the one go-git just
//     wrote, so the index silently goes back to the previous state.
//
// Neither can corrupt the project — every save stages the whole working tree
// before it commits, so a stale index only costs an empty commit attempt — but
// both are avoidable. openRepo makes go-git's index writes atomic (temp file +
// rename), and lockIndex holds index.lock around every index write the sidecar
// makes, so the CLI's opportunistic refresh backs off instead of racing it.
// Objects and refs need nothing: go-git writes both through temp files and
// renames, and the CLI's `git status` writes neither.

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"time"

	"github.com/go-git/go-billy/v6"
	"github.com/go-git/go-billy/v6/osfs"
	git "github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing/cache"
	"github.com/go-git/go-git/v6/storage/filesystem"
)

// openRepo opens the repository at dir (a working tree with a .git
// directory) with atomic index writes.
func openRepo(dir string) (*git.Repository, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	dot := osfs.New(filepath.Join(abs, git.GitDirName), osfs.WithBoundOS())
	if _, err := dot.Stat(""); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, git.ErrRepositoryNotExists
		}
		return nil, err
	}
	storage := filesystem.NewStorage(atomicIndexFS{dot}, cache.NewObjectLRUDefault())
	return git.Open(storage, osfs.New(abs, osfs.WithBoundOS()))
}

// atomicIndexFS hands go-git a temp file when it creates "index" and renames
// it into place on Close.
type atomicIndexFS struct{ billy.Filesystem }

func (f atomicIndexFS) Create(name string) (billy.File, error) {
	if path.Clean(filepath.ToSlash(name)) != "index" {
		return f.Filesystem.Create(name)
	}
	tmp, err := f.TempFile("", "index.snapshot-sidecar-")
	if err != nil {
		return nil, err
	}
	return &renameOnClose{File: tmp, fs: f.Filesystem, target: name}, nil
}

// Capabilities and Chmod are forwarded: go-git type-asserts for them.
func (f atomicIndexFS) Capabilities() billy.Capability { return billy.Capabilities(f.Filesystem) }

func (f atomicIndexFS) Chmod(name string, mode os.FileMode) error {
	if c, ok := f.Filesystem.(billy.Chmod); ok {
		return c.Chmod(name, mode)
	}
	return nil
}

type renameOnClose struct {
	billy.File
	fs     billy.Filesystem
	target string
}

func (r *renameOnClose) Close() error {
	if err := r.File.Close(); err != nil {
		_ = r.fs.Remove(r.Name())
		return err
	}
	if err := r.fs.Rename(r.Name(), r.target); err != nil {
		_ = r.fs.Remove(r.Name())
		return err
	}
	return nil
}

// staleIndexLock is how old .git/index.lock must be before it is taken for
// the leftover of a killed git process. git holds it for milliseconds on a
// project this size.
const staleIndexLock = 2 * time.Minute

// indexLockWait is how long lockIndex retries a lock held by a live process
// (a `git status` refresh) before the operation is skipped for this round.
const indexLockWait = 2 * time.Second

// errIndexLocked: another git process holds .git/index.lock. The operation
// is skipped and retried by the next save or sync.
var errIndexLocked = errors.New("index is locked by another git process (.git/index.lock)")

// lockIndex takes .git/index.lock for the duration of an index write. See the
// file comment.
func (b *gitBackend) lockIndex() (func(), error) {
	lockPath := filepath.Join(b.cfg.ProjectDir, git.GitDirName, "index.lock")
	deadline := time.Now().Add(indexLockWait)
	for {
		f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
		if err == nil {
			_ = f.Close()
			return func() { _ = os.Remove(lockPath) }, nil
		}
		if !errors.Is(err, fs.ErrExist) {
			return nil, fmt.Errorf("take index lock: %w", err)
		}
		if fi, serr := os.Stat(lockPath); serr == nil && time.Since(fi.ModTime()) > staleIndexLock {
			b.logger.Warn("removing stale index lock", "age", time.Since(fi.ModTime()).Round(time.Second).String())
			if err := os.Remove(lockPath); err != nil && !errors.Is(err, fs.ErrNotExist) {
				return nil, fmt.Errorf("remove stale index lock: %w", err)
			}
			continue
		}
		if time.Now().After(deadline) {
			return nil, errIndexLocked
		}
		time.Sleep(20 * time.Millisecond)
	}
}
