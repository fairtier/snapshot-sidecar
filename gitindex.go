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
// go-git writes ref files (HEAD, refs/...) in place too, so a CLI reading the
// branch at that moment sees an empty file ("your current branch appears to
// be broken").
//
// None of this can corrupt the project — every save stages the whole working
// tree before it commits, so a stale index only costs an empty commit attempt
// — but all of it is avoidable. openRepo makes go-git's index and ref writes
// atomic (temp file + rename), and lockIndex holds index.lock around every
// index write the sidecar makes, so the CLI's opportunistic refresh backs off
// instead of racing it. Objects need nothing: go-git writes them through temp
// files and renames, as it does packed-refs.

import (
	"bytes"
	"crypto/sha1" //nolint:gosec // git's index checksum, not a security use
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"

	"github.com/go-git/go-billy/v6"
	"github.com/go-git/go-billy/v6/osfs"
	git "github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing/cache"
	"github.com/go-git/go-git/v6/storage/filesystem"
)

// openRepo opens the repository at dir (a working tree with a .git
// directory) with atomic index and ref writes.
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
	opts := &repoOpts{}
	storage := filesystem.NewStorage(atomicIndexFS{Filesystem: dot, opts: opts}, cache.NewObjectLRUDefault())
	repo, err := git.Open(storage, osfs.New(abs, osfs.WithBoundOS()))
	if err != nil {
		return nil, err
	}
	if cfg, err := repo.Config(); err == nil {
		opts.skipHash = cfg.Raw.Section("index").Option("skipHash") == "true"
	}
	return repo, nil
}

// atomicIndexFS hands go-git a temp file when it creates the index or a ref
// and renames it into place on Close.
//
// go-git updates a ref by truncating and rewriting it in place when the
// filesystem reports billy.ReadAndWriteCapability, and through Create when it
// does not; Capabilities hides that one capability so refs come through
// Create. The compare-and-swap go-git then does is a read before the write
// instead of under a file lock — the sidecar is the only go-git writer of
// this repository and serializes its own writes (busyMu).
type atomicIndexFS struct {
	billy.Filesystem
	opts *repoOpts
}

// repoOpts carries repository config the wrapper needs, read once the
// repository is open.
type repoOpts struct{ skipHash bool }

func (f atomicIndexFS) Create(name string) (billy.File, error) {
	clean := path.Clean(filepath.ToSlash(name))
	isIndex := clean == "index"
	if !isIndex && clean != "HEAD" && !strings.HasPrefix(clean, "refs/") {
		return f.Filesystem.Create(name)
	}
	// Next to the checkout's temp files: same filesystem, cleaned at start.
	if err := f.MkdirAll(checkoutTmpDir, 0o755); err != nil {
		return nil, err
	}
	tmp, err := f.TempFile(checkoutTmpDir, "write-")
	if err != nil {
		return nil, err
	}
	if !isIndex {
		if err := f.MkdirAll(path.Dir(clean), 0o755); err != nil {
			_ = f.Remove(tmp.Name())
			return nil, err
		}
	}
	return &renameOnClose{File: tmp, fs: f, target: name, isIndex: isIndex}, nil
}

// Capabilities and Chmod are forwarded: go-git type-asserts for them.
func (f atomicIndexFS) Capabilities() billy.Capability {
	return billy.Capabilities(f.Filesystem) &^ billy.ReadAndWriteCapability
}

func (f atomicIndexFS) Chmod(name string, mode os.FileMode) error {
	if c, ok := f.Filesystem.(billy.Chmod); ok {
		return c.Chmod(name, mode)
	}
	return nil
}

// renameOnClose replaces the target on Close only with a complete file.
// go-git closes the file even after a failed write (a deferred Close), so
// Close must not trust that it was handed a whole one: a write error, or an
// index whose trailing checksum does not match its content, is discarded and
// the old file stays.
type renameOnClose struct {
	billy.File
	fs       atomicIndexFS
	target   string
	isIndex  bool
	writeErr error
}

func (r *renameOnClose) Write(p []byte) (int, error) {
	n, err := r.File.Write(p)
	if err != nil && r.writeErr == nil {
		r.writeErr = err
	}
	return n, err
}

func (r *renameOnClose) Close() error {
	tmp := r.Name()
	err := r.writeErr
	if err == nil {
		if s, ok := r.File.(interface{ Sync() error }); ok {
			err = s.Sync()
		}
	}
	if cerr := r.File.Close(); err == nil {
		err = cerr
	}
	if err == nil && r.isIndex {
		err = verifyIndexFile(r.fs, tmp, r.fs.opts.skipHash)
	}
	if err == nil {
		// billy creates temp files 0600; git writes these 0644, and the app
		// may run git as another user of the same group.
		err = r.fs.Chmod(tmp, 0o644)
	}
	if err == nil {
		err = r.fs.Rename(tmp, r.target)
	}
	if err != nil {
		_ = r.fs.Remove(tmp)
		return fmt.Errorf("write %s: %w", r.target, err)
	}
	return nil
}

// verifyIndexFile checks the "DIRC" signature and the trailing checksum
// (SHA-1, or SHA-256 in a sha256 repository) over the rest of the file.
func verifyIndexFile(fsys billy.Filesystem, name string, skipHash bool) error {
	f, err := fsys.Open(name)
	if err != nil {
		return err
	}
	data, err := io.ReadAll(f)
	_ = f.Close()
	if err != nil {
		return err
	}
	if len(data) < 12 || string(data[:4]) != "DIRC" {
		return errors.New("incomplete index: bad header")
	}
	// With index.skipHash=true the trailer is all zeros by design; only
	// then is a zero trailer accepted (a truncated index can end in zero
	// padding).
	if skipHash {
		if n := len(data) - sha1.Size; n >= 12 && bytes.Equal(data[n:], make([]byte, sha1.Size)) {
			return nil
		}
	}
	if n := len(data) - sha1.Size; n >= 12 {
		if sum := sha1.Sum(data[:n]); bytes.Equal(sum[:], data[n:]) {
			return nil
		}
	}
	if n := len(data) - sha256.Size; n >= 12 {
		if sum := sha256.Sum256(data[:n]); bytes.Equal(sum[:], data[n:]) {
			return nil
		}
	}
	return errors.New("incomplete index: checksum mismatch")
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
