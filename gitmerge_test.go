package main

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-git/go-billy/v6/osfs"
	git "github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/object"
)

// Two editors on one repo: the sidecar's clone (the app writing to disk) and
// a writer clone standing in for a console/API that commits to the remote
// directly. All against a bare remote on disk.

// writerCfg is the editor instance: autosave on, so sync may commit.
func writerCfg(dir, remote string) envConfig {
	cfg := testCfg(dir, remote)
	cfg.AutosaveInterval = 5 * time.Minute
	return cfg
}

func writeFile(t *testing.T, dir, name, content string) {
	t.Helper()
	path := filepath.Join(dir, filepath.FromSlash(name))
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func readFile(t *testing.T, dir, name string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, filepath.FromSlash(name)))
	if err != nil {
		t.Fatalf("read %s: %v", name, err)
	}
	return string(data)
}

func assertMissing(t *testing.T, dir, name string) {
	t.Helper()
	if _, err := os.Lstat(filepath.Join(dir, filepath.FromSlash(name))); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("%s exists on disk (err=%v), want it gone", name, err)
	}
}

func localHead(t *testing.T, b *gitBackend) plumbing.Hash {
	t.Helper()
	ref, err := b.repo.Head()
	if err != nil {
		t.Fatalf("head: %v", err)
	}
	return ref.Hash()
}

func assertAncestor(t *testing.T, b *gitBackend, ancestor, of plumbing.Hash) {
	t.Helper()
	a, err := b.repo.CommitObject(ancestor)
	if err != nil {
		t.Fatalf("commit %s: %v", ancestor, err)
	}
	c, err := b.repo.CommitObject(of)
	if err != nil {
		t.Fatalf("commit %s: %v", of, err)
	}
	if ok, err := a.IsAncestor(c); err != nil || !ok {
		t.Errorf("%s is not an ancestor of %s (err=%v)", ancestor, of, err)
	}
}

// readRemoteFile reads name at branch on the bare remote; "" when absent.
func readRemoteFile(t *testing.T, remote, branch, name string) string {
	t.Helper()
	repo, err := git.PlainOpen(remote)
	if err != nil {
		t.Fatalf("open remote: %v", err)
	}
	ref, err := repo.Reference(plumbing.NewBranchReferenceName(branch), true)
	if err != nil {
		t.Fatalf("remote %s: %v", branch, err)
	}
	c, err := repo.CommitObject(ref.Hash())
	if err != nil {
		t.Fatal(err)
	}
	f, err := c.File(name)
	if errors.Is(err, object.ErrFileNotFound) {
		return ""
	}
	if err != nil {
		t.Fatalf("remote %s:%s: %v", branch, name, err)
	}
	content, err := f.Contents()
	if err != nil {
		t.Fatal(err)
	}
	return content
}

func mustSync(t *testing.T, b *gitBackend) string {
	t.Helper()
	if err := b.syncOnce(t.Context()); err != nil {
		t.Fatalf("syncOnce: %v", err)
	}
	b.stateMu.Lock()
	defer b.stateMu.Unlock()
	return b.state.LastSyncResult
}

func commitCount(t *testing.T, b *gitBackend) int {
	t.Helper()
	iter, err := b.repo.Log(&git.LogOptions{From: localHead(t, b)})
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	_ = iter.ForEach(func(*object.Commit) error { n++; return nil })
	return n
}

// ── disjoint paths ───────────────────────────────────────────────────────────

// The reported failure: the app edits one file, the console commits another;
// the next sync must take the console's file in and publish the app's edit,
// without waiting for autosave.
func TestSyncWriterReplaysDisjointEdits(t *testing.T) {
	remote, _ := seededRemote(t)
	dir := t.TempDir()
	b := mustBackend(t, writerCfg(dir, remote))

	writeFile(t, dir, "dashboards/app.yaml", "edited in the app\n")
	w := newWriter(t, remote)
	consoleCommit := w.commitFiles(map[string]string{"dashboards/console.yaml": "saved by the console\n"}, "console save")
	w.push()

	if got := mustSync(t, b); got != "rebased" {
		t.Fatalf("sync result = %q, want rebased", got)
	}
	if got := readFile(t, dir, "dashboards/console.yaml"); got != "saved by the console\n" {
		t.Errorf("console file on disk = %q", got)
	}
	if got := readFile(t, dir, "dashboards/app.yaml"); got != "edited in the app\n" {
		t.Errorf("app file on disk = %q", got)
	}
	head := localHead(t, b)
	if got := remoteHead(t, remote); got != head {
		t.Errorf("remote head = %s, want %s", got, head)
	}
	assertAncestor(t, b, consoleCommit, head)
	if got := readRemoteFile(t, remote, "main", "dashboards/app.yaml"); got != "edited in the app\n" {
		t.Errorf("remote app.yaml = %q", got)
	}
	if state := b.refreshState(); state != "in-sync" {
		t.Errorf("state = %q, want in-sync", state)
	}
}

// Several local commits replay as several commits, keeping their messages.
func TestReconcileReplaysEachLocalCommit(t *testing.T) {
	remote, _ := seededRemote(t)
	dir := t.TempDir()
	b := mustBackend(t, writerCfg(dir, remote))

	writeFile(t, dir, "a.yaml", "a\n")
	if _, err := b.commitDirty(t.Context(), "first"); err != nil {
		t.Fatal(err)
	}
	writeFile(t, dir, "b.yaml", "b\n")
	if _, err := b.commitDirty(t.Context(), "second"); err != nil {
		t.Fatal(err)
	}
	w := newWriter(t, remote)
	w.commitFiles(map[string]string{"c.yaml": "c\n"}, "remote")
	w.push()

	if got := mustSync(t, b); got != "rebased" {
		t.Fatalf("sync result = %q, want rebased", got)
	}
	// seed + remote + two replayed
	if n := commitCount(t, b); n != 4 {
		t.Errorf("history has %d commits, want 4", n)
	}
	head, err := b.repo.CommitObject(localHead(t, b))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(head.Message, "snapshot-sidecar: second") || !strings.Contains(head.Message, "Replayed-From: ") {
		t.Errorf("replayed head message = %q", head.Message)
	}
}

// A local change that was made and then undone must not undo the remote's
// change of the same path.
func TestReconcileKeepsRemoteChangeOverLocalRevert(t *testing.T) {
	remote, _ := seededRemote(t)
	dir := t.TempDir()
	b := mustBackend(t, writerCfg(dir, remote))

	writeFile(t, dir, "README.md", "local draft\n")
	if _, err := b.commitDirty(t.Context(), "draft"); err != nil {
		t.Fatal(err)
	}
	writeFile(t, dir, "README.md", "# project\n") // back to the seed
	writeFile(t, dir, "other.yaml", "o\n")
	if _, err := b.commitDirty(t.Context(), "revert"); err != nil {
		t.Fatal(err)
	}
	w := newWriter(t, remote)
	w.commitFiles(map[string]string{"README.md": "remote readme\n"}, "remote readme")
	w.push()

	if got := mustSync(t, b); got != "rebased" {
		t.Fatalf("sync result = %q, want rebased (no conflict: the local net change is none)", got)
	}
	if got := readFile(t, dir, "README.md"); got != "remote readme\n" {
		t.Errorf("README on disk = %q, want the remote version", got)
	}
	if got := readRemoteFile(t, remote, "main", "README.md"); got != "remote readme\n" {
		t.Errorf("README on remote = %q, want the remote version", got)
	}
	if got := readRemoteFile(t, remote, "main", "other.yaml"); got != "o\n" {
		t.Errorf("other.yaml on remote = %q", got)
	}
}

// A reader never commits: it pulls around uncommitted edits on other paths.
func TestSyncReaderPullsAroundUncommittedEdits(t *testing.T) {
	remote, _ := seededRemote(t)
	dir := t.TempDir()
	b := mustBackend(t, testCfg(dir, remote)) // AutosaveInterval 0: reader

	writeFile(t, dir, "wip.txt", "wip\n")
	w := newWriter(t, remote)
	remoteCommit := w.commitFiles(map[string]string{"remote.txt": "r\n"}, "remote edit")
	w.push()

	if got := mustSync(t, b); got != "pulled" {
		t.Fatalf("sync result = %q, want pulled", got)
	}
	if got := readFile(t, dir, "remote.txt"); got != "r\n" {
		t.Errorf("remote.txt = %q", got)
	}
	if got := readFile(t, dir, "wip.txt"); got != "wip\n" {
		t.Errorf("wip.txt = %q", got)
	}
	if got := localHead(t, b); got != remoteCommit {
		t.Errorf("head = %s, want the remote commit %s", got, remoteCommit)
	}
	if got := readRemoteFile(t, remote, "main", "wip.txt"); got != "" {
		t.Error("a reader pushed its uncommitted edit")
	}
	if state := b.refreshState(); state != "dirty" {
		t.Errorf("state = %q, want dirty", state)
	}
}

// …but not over them: an incoming change to an edited path blocks the sync
// and leaves the file alone.
func TestSyncReaderBlockedBySameFileEdit(t *testing.T) {
	remote, seedHead := seededRemote(t)
	dir := t.TempDir()
	b := mustBackend(t, testCfg(dir, remote))

	writeFile(t, dir, "README.md", "local edit\n")
	w := newWriter(t, remote)
	w.commitFiles(map[string]string{"README.md": "remote edit\n", "x.txt": "x\n"}, "remote edit")
	w.push()

	if got := mustSync(t, b); got != "blocked" {
		t.Fatalf("sync result = %q, want blocked", got)
	}
	if got := readFile(t, dir, "README.md"); got != "local edit\n" {
		t.Errorf("README.md = %q, the local edit was overwritten", got)
	}
	assertMissing(t, dir, "x.txt") // nothing is written when one path blocks
	if got := localHead(t, b); got != seedHead {
		t.Errorf("head moved to %s", got)
	}
	b.stateMu.Lock()
	lastErr := b.state.LastError
	b.stateMu.Unlock()
	if !strings.Contains(lastErr, "README.md") {
		t.Errorf("lastError = %q, want it to name README.md", lastErr)
	}
}

// ── same path ────────────────────────────────────────────────────────────────

func TestSyncSamePathConflict(t *testing.T) {
	remote, _ := seededRemote(t)
	dir := t.TempDir()
	b := mustBackend(t, writerCfg(dir, remote))

	writeFile(t, dir, "dashboards/d.yaml", "app version\n")
	writeFile(t, dir, "dashboards/other.yaml", "app only\n")
	w := newWriter(t, remote)
	w.commitFiles(map[string]string{"dashboards/d.yaml": "console version\n"}, "console save")
	w.push()

	if got := mustSync(t, b); got != "conflict" {
		t.Fatalf("sync result = %q, want conflict", got)
	}

	// The tracked branch and the disk carry the remote version of the
	// conflicting path and the local version of everything else.
	if got := readFile(t, dir, "dashboards/d.yaml"); got != "console version\n" {
		t.Errorf("d.yaml on disk = %q, want the remote version", got)
	}
	if got := readRemoteFile(t, remote, "main", "dashboards/d.yaml"); got != "console version\n" {
		t.Errorf("d.yaml on main = %q, want the remote version", got)
	}
	if got := readRemoteFile(t, remote, "main", "dashboards/other.yaml"); got != "app only\n" {
		t.Errorf("other.yaml on main = %q, want the local edit", got)
	}

	// The local side is on the conflict branch.
	b.stateMu.Lock()
	c := b.state.LastConflict
	b.stateMu.Unlock()
	if c == nil {
		t.Fatal("no conflict recorded")
	}
	if !slices.Equal(c.Paths, []string{"dashboards/d.yaml"}) || c.Resolution != "remote" {
		t.Errorf("conflict = %+v", c)
	}
	if got := readRemoteFile(t, remote, c.Branch, "dashboards/d.yaml"); got != "app version\n" {
		t.Errorf("d.yaml on %s = %q, want the local version", c.Branch, got)
	}
	if state := b.refreshState(); state != "in-sync" {
		t.Errorf("state = %q, want in-sync", state)
	}

	// The record survives a restart, and /debug/sync-status shows it.
	b2 := mustBackend(t, writerCfg(dir, remote))
	data, err := json.Marshal(b2.state)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), `"branch":"`+c.Branch+`"`) {
		t.Errorf("restarted sync-status = %s, want the conflict branch", data)
	}

	// A further sync is a no-op.
	if got := mustSync(t, b2); got != "up-to-date" {
		t.Errorf("follow-up sync = %q, want up-to-date", got)
	}
}

func TestSaveReportsConflict(t *testing.T) {
	remote, _ := seededRemote(t)
	dir := t.TempDir()
	b := mustBackend(t, writerCfg(dir, remote))

	writeFile(t, dir, "README.md", "app\n")
	w := newWriter(t, remote)
	w.commitFiles(map[string]string{"README.md": "console\n"}, "console save")
	w.push()

	if status := trigger(t, b); status != "conflict" {
		t.Fatalf("save = %q, want conflict", status)
	}
	if got := readFile(t, dir, "README.md"); got != "console\n" {
		t.Errorf("README.md = %q, want the remote version", got)
	}
}

// A local file under a path the remote turned into a file (and the other way
// round) cannot be applied: it is a conflict too.
func TestReconcileFileDirectoryCollision(t *testing.T) {
	remote, _ := seededRemote(t)
	dir := t.TempDir()
	b := mustBackend(t, writerCfg(dir, remote))

	writeFile(t, dir, "a/b.yaml", "local dir\n")
	writeFile(t, dir, "keep.yaml", "k\n")
	w := newWriter(t, remote)
	w.commitFiles(map[string]string{"a": "remote file\n"}, "remote file a")
	w.push()

	if got := mustSync(t, b); got != "conflict" {
		t.Fatalf("sync result = %q, want conflict", got)
	}
	if got := readFile(t, dir, "a"); got != "remote file\n" {
		t.Errorf("a on disk = %q", got)
	}
	if got := readRemoteFile(t, remote, "main", "keep.yaml"); got != "k\n" {
		t.Errorf("keep.yaml on main = %q", got)
	}
	b.stateMu.Lock()
	c := b.state.LastConflict
	b.stateMu.Unlock()
	if c == nil || !slices.Equal(c.Paths, []string{"a/b.yaml"}) {
		t.Fatalf("conflict = %+v, want a/b.yaml", c)
	}
	if got := readRemoteFile(t, remote, c.Branch, "a/b.yaml"); got != "local dir\n" {
		t.Errorf("a/b.yaml on %s = %q", c.Branch, got)
	}
}

// ── upgrade: a clone an earlier version left diverged ────────────────────────

// divergeLikeOldVersion produces what the previous release left on a volume:
// a local commit the remote rejected, with the remote ahead on its own line.
func divergeLikeOldVersion(t *testing.T, dir, remote string, local, remoteFiles map[string]string) {
	t.Helper()
	b := mustBackend(t, testCfg(dir, remote))
	for name, content := range local {
		writeFile(t, dir, name, content)
	}
	if _, err := b.commitDirty(t.Context(), "save"); err != nil {
		t.Fatal(err)
	}
	w := newWriter(t, remote)
	w.commitFiles(remoteFiles, "console save")
	w.push()
	if err := b.fetch(t.Context(), b.repo); err != nil {
		t.Fatal(err)
	}
	if state := b.refreshState(); state != "diverged" {
		t.Fatalf("setup: state = %q, want diverged", state)
	}
}

func TestRestoreRecoversDivergedClone(t *testing.T) {
	remote, _ := seededRemote(t)
	dir := t.TempDir()
	divergeLikeOldVersion(t, dir, remote,
		map[string]string{"local.yaml": "l\n"},
		map[string]string{"remote.yaml": "r\n"})

	// The init container of the new version (a reader) reconciles it.
	cfg := testCfg(dir, remote)
	if err := restoreGit(t.Context(), testLogger(), cfg); err != nil {
		t.Fatalf("restore: %v", err)
	}
	b := mustBackend(t, cfg)
	if state := b.refreshState(); state != "in-sync" {
		t.Errorf("state = %q, want in-sync", state)
	}
	if got := readRemoteFile(t, remote, "main", "local.yaml"); got != "l\n" {
		t.Errorf("local.yaml on remote = %q", got)
	}
	if got := readFile(t, dir, "remote.yaml"); got != "r\n" {
		t.Errorf("remote.yaml on disk = %q", got)
	}
}

func TestSyncRecoversDivergedCloneWithConflict(t *testing.T) {
	remote, _ := seededRemote(t)
	dir := t.TempDir()
	divergeLikeOldVersion(t, dir, remote,
		map[string]string{"d.yaml": "local\n"},
		map[string]string{"d.yaml": "remote\n"})

	b := mustBackend(t, writerCfg(dir, remote))
	if got := mustSync(t, b); got != "conflict" {
		t.Fatalf("sync result = %q, want conflict", got)
	}
	if state := b.refreshState(); state != "in-sync" {
		t.Errorf("state = %q, want in-sync", state)
	}
	if got := readFile(t, dir, "d.yaml"); got != "remote\n" {
		t.Errorf("d.yaml = %q, want the remote version", got)
	}
}

// ── steady state ─────────────────────────────────────────────────────────────

// A short sync interval must cost nothing when nothing moved: no commit, no
// index write, no lock left behind.
func TestSyncRepeatedWithoutChangesIsANoop(t *testing.T) {
	remote, _ := seededRemote(t)
	dir := t.TempDir()
	b := mustBackend(t, writerCfg(dir, remote))
	writeFile(t, dir, "wip.yaml", "uncommitted\n") // left for autosave

	head := localHead(t, b)
	indexPath := filepath.Join(dir, ".git", "index")
	before, err := os.Stat(indexPath)
	if err != nil {
		t.Fatal(err)
	}
	for range 5 {
		if got := mustSync(t, b); got != "up-to-date" {
			t.Fatalf("sync result = %q, want up-to-date", got)
		}
	}
	if got := localHead(t, b); got != head {
		t.Errorf("head moved to %s", got)
	}
	after, err := os.Stat(indexPath)
	if err != nil {
		t.Fatal(err)
	}
	if !after.ModTime().Equal(before.ModTime()) {
		t.Error("an idle sync rewrote the index")
	}
	if _, err := os.Stat(filepath.Join(dir, ".git", "index.lock")); err == nil {
		t.Error("index.lock left behind")
	}
	if got := readFile(t, dir, "wip.yaml"); got != "uncommitted\n" {
		t.Errorf("wip.yaml = %q", got)
	}
}

// Two sidecar clones of one remote, both writing, converge.
func TestTwoWritersConverge(t *testing.T) {
	remote, _ := seededRemote(t)
	dirA, dirB := t.TempDir(), t.TempDir()
	a := mustBackend(t, writerCfg(dirA, remote))
	b := mustBackend(t, writerCfg(dirB, remote))

	writeFile(t, dirA, "a1.yaml", "a1\n")
	writeFile(t, dirB, "b1.yaml", "b1\n")
	if status := trigger(t, a); status != "created" {
		t.Fatalf("a save = %q", status)
	}
	if status := trigger(t, b); status != "created" {
		t.Fatalf("b save = %q (should reconcile onto a's push)", status)
	}
	writeFile(t, dirA, "a2.yaml", "a2\n")
	mustSync(t, a)
	mustSync(t, b)

	for _, dir := range []string{dirA, dirB} {
		for _, name := range []string{"a1.yaml", "b1.yaml", "a2.yaml"} {
			if got := readFile(t, dir, name); got != strings.TrimSuffix(name, ".yaml")+"\n" {
				t.Errorf("%s in %s = %q", name, dir, got)
			}
		}
	}
	if localHead(t, a) != localHead(t, b) || localHead(t, a) != remoteHead(t, remote) {
		t.Error("the two clones and the remote did not converge on one head")
	}
}

// ── index lock ───────────────────────────────────────────────────────────────

func TestIndexLockHeldByAnotherProcess(t *testing.T) {
	remote, _ := seededRemote(t)
	dir := t.TempDir()
	b := mustBackend(t, writerCfg(dir, remote))
	lock := filepath.Join(dir, ".git", "index.lock")

	writeFile(t, dir, "x.yaml", "x\n")
	if err := os.WriteFile(lock, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if status := trigger(t, b); status != "busy" {
		t.Fatalf("save with a fresh index.lock = %q, want busy", status)
	}
	if _, err := os.Stat(lock); err != nil {
		t.Fatal("a fresh index.lock held by someone else was removed")
	}

	// A lock older than staleIndexLock is a killed process's leftover.
	old := time.Now().Add(-2 * staleIndexLock)
	if err := os.Chtimes(lock, old, old); err != nil {
		t.Fatal(err)
	}
	if status := trigger(t, b); status != "created" {
		t.Fatalf("save with a stale index.lock = %q, want created", status)
	}
	if _, err := os.Stat(lock); err == nil {
		t.Error("index.lock left behind after the save")
	}
}

// ── checkout ─────────────────────────────────────────────────────────────────

// checkout writes nothing when one path holds neither version, and finishes
// a checkout that died half-way (paths already at the new version).
func TestCheckoutVerifiesBeforeWriting(t *testing.T) {
	remote, _ := seededRemote(t)
	dir := t.TempDir()
	b := mustBackend(t, testCfg(dir, remote))

	blob := func(content string) treeEntry {
		obj := b.repo.Storer.NewEncodedObject()
		obj.SetType(plumbing.BlobObject)
		wr, _ := obj.Writer()
		_, _ = wr.Write([]byte(content))
		_ = wr.Close()
		h, err := b.repo.Storer.SetEncodedObject(obj)
		if err != nil {
			t.Fatal(err)
		}
		return treeEntry{Mode: 0o100644, Hash: h}
	}
	from := flatTree{"one": blob("1\n"), "two": blob("2\n")}
	to := flatTree{"one": blob("1b\n"), "two": blob("2b\n")}

	writeFile(t, dir, "one", "1b\n")     // already at the new version
	writeFile(t, dir, "two", "edited\n") // neither
	err := b.checkout(from, to)
	var changed errWorktreeChanged
	if !errors.As(err, &changed) || changed.path != "two" {
		t.Fatalf("checkout err = %v, want errWorktreeChanged{two}", err)
	}
	if got := readFile(t, dir, "two"); got != "edited\n" {
		t.Errorf("two = %q, overwritten", got)
	}

	writeFile(t, dir, "two", "2\n")
	if err := b.checkout(from, to); err != nil {
		t.Fatalf("checkout: %v", err)
	}
	if readFile(t, dir, "one") != "1b\n" || readFile(t, dir, "two") != "2b\n" {
		t.Error("checkout did not reach the new version")
	}
	if entries, _ := os.ReadDir(filepath.Join(dir, ".git", checkoutTmpDir)); len(entries) != 0 {
		t.Errorf("temp files left: %v", entries)
	}
}

// go-git's index write goes to a temp file and replaces .git/index only on
// Close, so a concurrent reader (the git CLI) never sees a half-written index.
func TestIndexWriteIsAtomic(t *testing.T) {
	remote, _ := seededRemote(t)
	dir := t.TempDir()
	b := mustBackend(t, testCfg(dir, remote))
	indexPath := filepath.Join(dir, ".git", "index")
	before, err := os.ReadFile(indexPath)
	if err != nil {
		t.Fatal(err)
	}

	fsys := atomicIndexFS{osfs.New(filepath.Join(dir, ".git"), osfs.WithBoundOS())}
	f, err := fsys.Create("index")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("partial")); err != nil {
		t.Fatal(err)
	}
	mid, err := os.ReadFile(indexPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(mid) != string(before) {
		t.Fatal("index replaced before Close")
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(indexPath); string(got) != "partial" {
		t.Fatalf("index after Close = %q", got)
	}

	// And the backend's own handle uses it: a save leaves no temp file.
	if err := os.WriteFile(indexPath, before, 0o644); err != nil {
		t.Fatal(err)
	}
	writeFile(t, dir, "x.yaml", "x\n")
	if status := trigger(t, b); status != "created" {
		t.Fatalf("save = %q", status)
	}
	entries, err := os.ReadDir(filepath.Join(dir, ".git"))
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), "index.snapshot-sidecar-") {
			t.Errorf("temp index left: %s", e.Name())
		}
	}
}
