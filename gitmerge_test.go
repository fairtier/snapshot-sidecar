package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-git/go-billy/v6/osfs"
	git "github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/filemode"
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

// …and over them only by moving them aside: a reader authors nothing, so an
// edit of its own to a path the remote changed is preserved, not published,
// and does not hold back the rest of the pull.
func TestSyncReaderPreservesItsEditOfAChangedPath(t *testing.T) {
	remote, _ := seededRemote(t)
	dir := t.TempDir()
	b := mustBackend(t, testCfg(dir, remote))

	writeFile(t, dir, "README.md", "local edit\n")
	w := newWriter(t, remote)
	remoteCommit := w.commitFiles(map[string]string{"README.md": "remote edit\n", "x.txt": "x\n"}, "remote edit")
	w.push()

	if got := mustSync(t, b); got != "pulled" {
		t.Fatalf("sync result = %q, want pulled", got)
	}
	if got := readFile(t, dir, "README.md"); got != "remote edit\n" {
		t.Errorf("README.md = %q, want the remote version", got)
	}
	if got := readFile(t, dir, "x.txt"); got != "x\n" {
		t.Errorf("x.txt = %q", got)
	}
	if got := localHead(t, b); got != remoteCommit {
		t.Errorf("head = %s, want %s", got, remoteCommit)
	}
	assertPreserved(t, b, dir, "README.md", "local edit\n")
	if got := readRemoteFile(t, remote, "main", "README.md"); got != "remote edit\n" {
		t.Errorf("a reader published its edit: %q", got)
	}
}

// A writer does not move its own edits aside: a tracked file edited after
// the sync committed is put back and the sync stops, to commit it next time.
func TestCheckoutWriterStopsOnTrackedEdit(t *testing.T) {
	remote, _ := seededRemote(t)
	dir := t.TempDir()
	b := mustBackend(t, writerCfg(dir, remote))

	from := flatTree{"one": blobEntry(t, b, "1\n"), "two": blobEntry(t, b, "2\n")}
	to := flatTree{"one": blobEntry(t, b, "1b\n"), "two": blobEntry(t, b, "2b\n")}
	writeFile(t, dir, "one", "1b\n")     // already at the new version
	writeFile(t, dir, "two", "edited\n") // neither
	err := b.checkout(from, to, b.newAside())
	var changed errWorktreeChanged
	if !errors.As(err, &changed) || changed.path != "two" {
		t.Fatalf("checkout err = %v, want errWorktreeChanged{two}", err)
	}
	if got := readFile(t, dir, "two"); got != "edited\n" {
		t.Errorf("two = %q, overwritten", got)
	}

	writeFile(t, dir, "two", "2\n")
	if err := b.checkout(from, to, b.newAside()); err != nil {
		t.Fatalf("checkout: %v", err)
	}
	if readFile(t, dir, "one") != "1b\n" || readFile(t, dir, "two") != "2b\n" {
		t.Error("checkout did not reach the new version")
	}
	if entries, _ := os.ReadDir(filepath.Join(dir, ".git", checkoutTmpDir)); len(entries) != 0 {
		t.Errorf("temp files left: %v", entries)
	}
}

// ── obstructions git does not track ──────────────────────────────────────────

// An ignored file (the platform's rill.yaml) where the remote adds a tracked
// file: moved aside, the remote version written, nothing stuck.
func TestSyncMovesIgnoredFileAsideForRemoteFile(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  func(dir, remote string) envConfig
	}{{"writer", writerCfg}, {"reader", testCfg}} {
		t.Run(tc.name, func(t *testing.T) {
			remote, _ := seededRemote(t)
			dir := t.TempDir()
			b := mustBackend(t, tc.cfg(dir, remote))
			writeFile(t, dir, "rill.yaml", "platform copy\n") // ignored by the seed

			w := newWriter(t, remote)
			forced := commitForced(t, w, "rill.yaml", "committed through the API\n")

			if got := mustSync(t, b); got != "pulled" {
				t.Fatalf("sync result = %q, want pulled", got)
			}
			if got := readFile(t, dir, "rill.yaml"); got != "committed through the API\n" {
				t.Errorf("rill.yaml = %q", got)
			}
			if got := localHead(t, b); got != forced {
				t.Errorf("head = %s, want %s", got, forced)
			}
			assertPreserved(t, b, dir, "rill.yaml", "platform copy\n")
		})
	}
}

// An ignored file where the remote adds a directory must not fail restore
// (that kept the pod from starting).
func TestRestoreWithIgnoredFileWhereRemoteAddsDirectory(t *testing.T) {
	remote, _ := seededRemote(t)
	dir := t.TempDir()
	mustBackend(t, testCfg(dir, remote))
	writeFile(t, dir, "x.db", "duckdb file\n") // ignored by *.db

	w := newWriter(t, remote)
	commitForced(t, w, "x.db/readme.txt", "a directory now\n")

	if err := restoreGit(t.Context(), testLogger(), testCfg(dir, remote)); err != nil {
		t.Fatalf("restore: %v", err)
	}
	if got := readFile(t, dir, "x.db/readme.txt"); got != "a directory now\n" {
		t.Errorf("x.db/readme.txt = %q", got)
	}
	b := mustBackend(t, testCfg(dir, remote))
	mustSync(t, b) // loads nothing new, but the record is per process: check disk
	entries, err := filepath.Glob(filepath.Join(dir, ".git", preservedDir, "*", "x.db"))
	if err != nil || len(entries) != 1 {
		t.Fatalf("preserved x.db: %v %v", entries, err)
	}
	if data, _ := os.ReadFile(entries[0]); string(data) != "duckdb file\n" {
		t.Errorf("preserved x.db = %q", data)
	}
}

// A tracked directory turning into a file, with an empty subdirectory and an
// ignored file left in it.
func TestSyncDirectoryBecomesFileWithLeftovers(t *testing.T) {
	remote, _ := seededRemote(t)
	w := newWriter(t, remote)
	w.commitFiles(map[string]string{"a/b.yaml": "b\n"}, "dir a")
	w.push()
	dir := t.TempDir()
	b := mustBackend(t, testCfg(dir, remote))
	if err := os.MkdirAll(filepath.Join(dir, "a", "empty"), 0o755); err != nil {
		t.Fatal(err)
	}
	writeFile(t, dir, "a/cache.db", "ignored\n")

	wt, err := w.repo.Worktree()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wt.Remove("a/b.yaml"); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(filepath.Join(w.dir, "a")); err != nil {
		t.Fatal(err)
	}
	w.commitFiles(map[string]string{"a": "a file now\n"}, "a becomes a file")
	w.push()

	if got := mustSync(t, b); got != "pulled" {
		t.Fatalf("sync result = %q, want pulled (lastError %q)", got, b.state.LastError)
	}
	if got := readFile(t, dir, "a"); got != "a file now\n" {
		t.Errorf("a = %q", got)
	}
	// The leftover directory is preserved whole, ignored file included.
	b.stateMu.Lock()
	p := b.state.LastPreserved
	b.stateMu.Unlock()
	if p == nil || !slices.Equal(p.Paths, []string{"a"}) {
		t.Fatalf("lastPreserved = %+v, want [a]", p)
	}
	if got := readFile(t, dir, p.Dir+"/a/cache.db"); got != "ignored\n" {
		t.Errorf("preserved a/cache.db = %q", got)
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

	resp, err := b.save(t.Context())
	if err != nil {
		t.Fatalf("save: %v", err)
	}
	if resp.GetStatus() != "conflict" {
		t.Fatalf("save = %q, want conflict", resp.GetStatus())
	}
	if got := readFile(t, dir, "README.md"); got != "console\n" {
		t.Errorf("README.md = %q, want the remote version", got)
	}
	branch := resp.GetConflictBranch()
	if !strings.HasPrefix(branch, "conflict/main/") {
		t.Fatalf("conflict branch = %q", branch)
	}
	if got := readRemoteFile(t, remote, branch, "README.md"); got != "app\n" {
		t.Errorf("README.md on %s = %q, want the local version", branch, got)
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

// ── odd histories and file kinds ─────────────────────────────────────────────

// Unrelated histories (a clone that saved an import of its own before ever
// seeing the remote): files only the clone has are added, files both have
// with different content keep the remote version.
func TestReconcileUnrelatedHistories(t *testing.T) {
	remote, _ := seededRemote(t)
	dir := t.TempDir()
	b := mustBackend(t, writerCfg(dir, remote))

	// Replace the clone's history with an unrelated root commit.
	root, err := b.writeCommit(mustTree(t, b, flatTree{
		"README.md": blobEntry(t, b, "clone readme\n"),
		"mine.yaml": blobEntry(t, b, "mine\n"),
	}), plumbing.ZeroHash, *b.signature(), "unrelated import")
	if err != nil {
		t.Fatal(err)
	}
	c, err := b.repo.CommitObject(root)
	if err != nil {
		t.Fatal(err)
	}
	c.ParentHashes = nil
	obj := b.repo.Storer.NewEncodedObject()
	if err := c.Encode(obj); err != nil {
		t.Fatal(err)
	}
	root, err = b.repo.Storer.SetEncodedObject(obj)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.wt.Reset(&git.ResetOptions{Mode: git.MixedReset, Commit: root}); err != nil {
		t.Fatal(err)
	}
	writeFile(t, dir, "README.md", "clone readme\n")
	writeFile(t, dir, "mine.yaml", "mine\n")

	if got := mustSync(t, b); got != "conflict" {
		t.Fatalf("sync result = %q, want conflict", got)
	}
	if got := readRemoteFile(t, remote, "main", "README.md"); got != "# project\n" {
		t.Errorf("README on main = %q, want the remote version", got)
	}
	if got := readRemoteFile(t, remote, "main", "mine.yaml"); got != "mine\n" {
		t.Errorf("mine.yaml on main = %q", got)
	}
}

// Symlinks and the executable bit travel through a reconcile.
func TestReconcileSymlinkAndExecutable(t *testing.T) {
	remote, _ := seededRemote(t)
	dir := t.TempDir()
	b := mustBackend(t, writerCfg(dir, remote))

	writeFile(t, dir, "local.yaml", "l\n")
	w := newWriter(t, remote)
	writeFile(t, w.dir, "run.sh", "#!/bin/sh\n")
	if err := os.Chmod(filepath.Join(w.dir, "run.sh"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("README.md", filepath.Join(w.dir, "link")); err != nil {
		t.Fatal(err)
	}
	w.commitFiles(map[string]string{}, "script and link")
	w.push()

	if got := mustSync(t, b); got != "rebased" {
		t.Fatalf("sync result = %q, want rebased", got)
	}
	fi, err := os.Stat(filepath.Join(dir, "run.sh"))
	if err != nil || fi.Mode().Perm()&0o100 == 0 {
		t.Errorf("run.sh not executable: %v %v", fi, err)
	}
	if target, err := os.Readlink(filepath.Join(dir, "link")); err != nil || target != "README.md" {
		t.Errorf("link = %q, %v", target, err)
	}
	if state := b.refreshState(); state != "in-sync" {
		t.Errorf("state = %q, want in-sync", state)
	}
}

// A conflict is recorded as soon as the local side is on its branch, even if
// the checkout then cannot run (here: another process holds the index lock).
func TestConflictRecordedEvenIfCheckoutStops(t *testing.T) {
	remote, _ := seededRemote(t)
	dir := t.TempDir()
	b := mustBackend(t, writerCfg(dir, remote))

	writeFile(t, dir, "README.md", "app\n")
	if _, err := b.commitDirty(t.Context(), "save"); err != nil {
		t.Fatal(err)
	}
	w := newWriter(t, remote)
	w.commitFiles(map[string]string{"README.md": "console\n"}, "console")
	w.push()
	if err := os.WriteFile(filepath.Join(dir, ".git", "index.lock"), nil, 0o644); err != nil {
		t.Fatal(err)
	}

	if got := mustSync(t, b); got != "skipped" {
		t.Fatalf("sync result = %q, want skipped", got)
	}
	if got := readFile(t, dir, "README.md"); got != "app\n" {
		t.Errorf("README.md = %q, changed while the index was locked", got)
	}
	b.stateMu.Lock()
	c := b.state.LastConflict
	b.stateMu.Unlock()
	if c == nil {
		t.Fatal("conflict not recorded")
	}
	if got := readRemoteFile(t, remote, c.Branch, "README.md"); got != "app\n" {
		t.Errorf("conflict branch README = %q", got)
	}
}

// commitForced commits a path the repo's .gitignore matches, as an API that
// writes through the git server (and never reads .gitignore) can.
func commitForced(t *testing.T, w *writer, name, content string) plumbing.Hash {
	t.Helper()
	writeFile(t, w.dir, name, content)
	wt, err := w.repo.Worktree()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wt.Add(name); err != nil {
		t.Fatalf("add %s: %v", name, err)
	}
	h, err := wt.Commit("api write", &git.CommitOptions{
		Author: &object.Signature{Name: "API", Email: "api@example.com"},
	})
	if err != nil {
		t.Fatalf("commit: %v", err)
	}
	w.push()
	return h
}

func blobEntry(t *testing.T, b *gitBackend, content string) treeEntry {
	t.Helper()
	obj := b.repo.Storer.NewEncodedObject()
	obj.SetType(plumbing.BlobObject)
	wr, err := obj.Writer()
	if err != nil {
		t.Fatal(err)
	}
	_, _ = wr.Write([]byte(content))
	_ = wr.Close()
	h, err := b.repo.Storer.SetEncodedObject(obj)
	if err != nil {
		t.Fatal(err)
	}
	return treeEntry{Mode: filemode.Regular, Hash: h}
}

func mustTree(t *testing.T, b *gitBackend, ft flatTree) plumbing.Hash {
	t.Helper()
	h, err := b.writeTree(ft)
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func assertPreserved(t *testing.T, b *gitBackend, dir, path, content string) {
	t.Helper()
	b.stateMu.Lock()
	p := b.state.LastPreserved
	b.stateMu.Unlock()
	if p == nil || !slices.Contains(p.Paths, path) {
		t.Fatalf("lastPreserved = %+v, want %s in it", p, path)
	}
	if got := readFile(t, dir, p.Dir+"/"+path); got != content {
		t.Errorf("preserved %s = %q, want %q", path, got, content)
	}
}

// go-git's index write goes to a temp file and replaces .git/index only on
// Close, only when complete, and with git's 0644 mode.
func TestIndexWriteIsAtomic(t *testing.T) {
	remote, _ := seededRemote(t)
	dir := t.TempDir()
	b := mustBackend(t, testCfg(dir, remote))
	indexPath := filepath.Join(dir, ".git", "index")
	before, err := os.ReadFile(indexPath)
	if err != nil {
		t.Fatal(err)
	}
	fsys := atomicIndexFS{Filesystem: osfs.New(filepath.Join(dir, ".git"), osfs.WithBoundOS()), opts: &repoOpts{}}

	// A truncated index (a failed encode still gets closed) is discarded.
	f, err := fsys.Create("index")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(before[:len(before)/2]); err != nil {
		t.Fatal(err)
	}
	if mid, _ := os.ReadFile(indexPath); string(mid) != string(before) {
		t.Fatal("index replaced before Close")
	}
	if err := f.Close(); err == nil {
		t.Fatal("Close accepted a truncated index")
	}
	if got, _ := os.ReadFile(indexPath); string(got) != string(before) {
		t.Fatal("a truncated index replaced the good one")
	}

	// The backend's own handle goes through the wrapper: a save writes a
	// valid 0644 index and leaves no temp file.
	writeFile(t, dir, "x.yaml", "x\n")
	if status := trigger(t, b); status != "created" {
		t.Fatalf("save = %q", status)
	}
	fi, err := os.Stat(indexPath)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode().Perm() != 0o644 {
		t.Errorf("index mode = %v, want 0644", fi.Mode().Perm())
	}
	if err := verifyIndexFile(fsys, "index", false); err != nil {
		t.Errorf("index after save: %v", err)
	}
	if entries, _ := os.ReadDir(filepath.Join(dir, ".git", checkoutTmpDir)); len(entries) != 0 {
		t.Errorf("temp files left: %v", entries)
	}
}

// If an obstruction cannot be moved aside, it stays where it is — across a
// restart too (the temp directory, cleaned at start, never holds it).
func TestObstructionThatCannotBeMovedStaysInPlace(t *testing.T) {
	remote, _ := seededRemote(t)
	dir := t.TempDir()
	b := mustBackend(t, testCfg(dir, remote))
	writeFile(t, dir, "rill.yaml", "platform copy\n")
	// Make the preserved directory impossible to create.
	if err := os.WriteFile(filepath.Join(dir, ".git", preservedDir), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	w := newWriter(t, remote)
	commitForced(t, w, "rill.yaml", "committed through the API\n")

	if got := mustSync(t, b); got != "blocked" {
		t.Fatalf("sync result = %q, want blocked", got)
	}
	if got := readFile(t, dir, "rill.yaml"); got != "platform copy\n" {
		t.Fatalf("rill.yaml = %q, want it untouched", got)
	}
	mustBackend(t, testCfg(dir, remote)) // a restart
	if got := readFile(t, dir, "rill.yaml"); got != "platform copy\n" {
		t.Errorf("rill.yaml after restart = %q", got)
	}
}

// A writer does not hide a new, non-ignored file in .git: it stops, so the
// next tick commits the file and the conflict rule puts it on a branch.
func TestWriterStopsOnUntrackedFileInTheWay(t *testing.T) {
	remote, _ := seededRemote(t)
	dir := t.TempDir()
	b := mustBackend(t, writerCfg(dir, remote))
	writeFile(t, dir, "new.yaml", "created in the app\n")

	err := b.checkout(flatTree{}, flatTree{"new.yaml": blobEntry(t, b, "from the remote\n")}, b.newAside())
	var changed errWorktreeChanged
	if !errors.As(err, &changed) || changed.path != "new.yaml" {
		t.Fatalf("checkout err = %v, want errWorktreeChanged{new.yaml}", err)
	}
	if got := readFile(t, dir, "new.yaml"); got != "created in the app\n" {
		t.Errorf("new.yaml = %q", got)
	}

	// Through a full sync it ends as a conflict, with the app's file on the
	// conflict branch.
	w := newWriter(t, remote)
	w.commitFiles(map[string]string{"new.yaml": "from the remote\n"}, "remote adds new.yaml")
	w.push()
	if got := mustSync(t, b); got != "conflict" {
		t.Fatalf("sync result = %q, want conflict", got)
	}
	b.stateMu.Lock()
	c := b.state.LastConflict
	b.stateMu.Unlock()
	if got := readRemoteFile(t, remote, c.Branch, "new.yaml"); got != "created in the app\n" {
		t.Errorf("new.yaml on %s = %q", c.Branch, got)
	}
}

// Removing a tracked file never follows a parent the app replaced with a
// symlink out of the project.
func TestDeletionDoesNotFollowSymlinkedParent(t *testing.T) {
	remote, _ := seededRemote(t)
	w := newWriter(t, remote)
	w.commitFiles(map[string]string{"a/b.yaml": "b\n"}, "a/b")
	w.push()
	dir := t.TempDir()
	b := mustBackend(t, testCfg(dir, remote))

	outside := t.TempDir()
	writeFile(t, outside, "b.yaml", "b\n") // same content as the tracked file
	if err := os.RemoveAll(filepath.Join(dir, "a")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(dir, "a")); err != nil {
		t.Fatal(err)
	}
	wt, err := w.repo.Worktree()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wt.Remove("a/b.yaml"); err != nil {
		t.Fatal(err)
	}
	w.commitFiles(map[string]string{"c.yaml": "c\n"}, "drop a/b")
	w.push()

	if got := mustSync(t, b); got != "pulled" {
		t.Fatalf("sync result = %q, want pulled (lastError %q)", got, b.state.LastError)
	}
	if got := readFile(t, dir, "c.yaml"); got != "c\n" {
		t.Errorf("c.yaml = %q", got)
	}
	if got := readFile(t, outside, "b.yaml"); got != "b\n" {
		t.Errorf("file outside the project = %q, want it untouched", got)
	}
}

// Against the real git binary: `git status`, `git rev-parse HEAD` and
// `git log` run continuously on the same .git while the sidecar syncs and
// saves; neither side may see a broken repository.
func TestConcurrentGitCLI(t *testing.T) {
	gitBin, err := exec.LookPath("git")
	if err != nil {
		t.Skip("no git binary")
	}
	remote, _ := seededRemote(t)
	dir := t.TempDir()
	b := mustBackend(t, writerCfg(dir, remote))
	w := newWriter(t, remote)

	var stop atomic.Bool
	var cliErrs atomic.Int64
	done := make(chan struct{})
	go func() {
		defer close(done)
		for !stop.Load() {
			for _, args := range [][]string{{"status", "--porcelain"}, {"rev-parse", "HEAD"}, {"log", "-1", "--oneline"}} {
				if out, err := exec.Command(gitBin, append([]string{"-C", dir}, args...)...).CombinedOutput(); err != nil {
					cliErrs.Add(1)
					t.Logf("git %v: %v %s", args, err, out)
				}
			}
		}
	}()
	for i := range 15 {
		writeFile(t, dir, fmt.Sprintf("app/%d.yaml", i%4), fmt.Sprintf("app %d\n", i))
		if i%3 == 0 {
			writeFile(t, dir, "shared.yaml", fmt.Sprintf("app %d\n", i))
		}
		w.commitFiles(map[string]string{
			fmt.Sprintf("console/%d.yaml", i%3): fmt.Sprintf("c %d\n", i),
			"shared.yaml":                       fmt.Sprintf("console %d\n", i),
		}, "console")
		w.push()
		if err := b.syncOnce(t.Context()); err != nil {
			t.Fatalf("sync %d: %v", i, err)
		}
		if i%5 == 0 {
			trigger(t, b)
		}
		wt, err := w.repo.Worktree()
		if err != nil {
			t.Fatal(err)
		}
		if err := wt.Pull(&git.PullOptions{}); err != nil && !errors.Is(err, git.NoErrAlreadyUpToDate) {
			t.Fatalf("writer pull: %v", err)
		}
	}
	stop.Store(true)
	<-done
	if n := cliErrs.Load(); n > 0 {
		t.Errorf("git CLI failed %d times", n)
	}
	for _, d := range []string{dir, remote} {
		if out, err := exec.Command(gitBin, "-C", d, "fsck", "--strict", "--no-dangling").CombinedOutput(); err != nil {
			t.Errorf("git fsck %s: %v %s", d, err, out)
		}
	}
}

// The editor died with an unsaved edit and the remote changed the same file
// meanwhile. Restore must not move the edit aside: serve's writer commits it
// and the conflict rule puts it on a branch.
func TestRestoreKeepsUnsavedEditorWork(t *testing.T) {
	remote, _ := seededRemote(t)
	dir := t.TempDir()
	b := mustBackend(t, writerCfg(dir, remote))
	writeFile(t, dir, "d.yaml", "v1\n")
	if status := trigger(t, b); status != "created" {
		t.Fatalf("save = %q", status)
	}
	writeFile(t, dir, "d.yaml", "unsaved editor work\n")
	writeFile(t, dir, "new.yaml", "new editor file\n") // never committed
	w := newWriter(t, remote)
	w.commitFiles(map[string]string{"d.yaml": "console\n", "new.yaml": "console new\n"}, "console")
	w.push()

	// The init container: no AUTOSAVE_INTERVAL.
	if err := restoreGit(t.Context(), testLogger(), testCfg(dir, remote)); err != nil {
		t.Fatalf("restore: %v", err)
	}
	if got := readFile(t, dir, "d.yaml"); got != "unsaved editor work\n" {
		t.Fatalf("d.yaml after restore = %q, want the unsaved edit in place", got)
	}
	if got := readFile(t, dir, "new.yaml"); got != "new editor file\n" {
		t.Fatalf("new.yaml after restore = %q", got)
	}

	serve := mustBackend(t, writerCfg(dir, remote))
	if got := mustSync(t, serve); got != "conflict" {
		t.Fatalf("serve sync = %q, want conflict", got)
	}
	serve.stateMu.Lock()
	c := serve.state.LastConflict
	serve.stateMu.Unlock()
	if got := readRemoteFile(t, remote, c.Branch, "d.yaml"); got != "unsaved editor work\n" {
		t.Errorf("d.yaml on %s = %q", c.Branch, got)
	}
	if got := readRemoteFile(t, remote, c.Branch, "new.yaml"); got != "new editor file\n" {
		t.Errorf("new.yaml on %s = %q", c.Branch, got)
	}
}

// "Ignored" means what commitDirty's go-git Add skips. go-git does not honour
// .git/info/exclude, so a file listed only there is committed like any other
// — and therefore never blocks a writer: it goes through the conflict rule.
func TestInfoExcludeMatchesCommit(t *testing.T) {
	remote, _ := seededRemote(t)
	dir := t.TempDir()
	b := mustBackend(t, writerCfg(dir, remote))
	writeFile(t, dir, ".git/info/exclude", "local.cfg\n")
	writeFile(t, dir, "local.cfg", "machine-local\n")
	w := newWriter(t, remote)
	w.commitFiles(map[string]string{"local.cfg": "remote\n"}, "remote adds local.cfg")
	w.push()

	if got := mustSync(t, b); got != "conflict" {
		t.Fatalf("sync = %q, want conflict (lastError %q)", got, b.state.LastError)
	}
	b.stateMu.Lock()
	c := b.state.LastConflict
	b.stateMu.Unlock()
	if got := readRemoteFile(t, remote, c.Branch, "local.cfg"); got != "machine-local\n" {
		t.Errorf("local.cfg on %s = %q", c.Branch, got)
	}
	if got := mustSync(t, b); got != "up-to-date" {
		t.Errorf("follow-up sync = %q, want up-to-date", got)
	}
}

// What was moved aside stays reported after a restart.
func TestPreservedRecordSurvivesRestart(t *testing.T) {
	remote, _ := seededRemote(t)
	dir := t.TempDir()
	b := mustBackend(t, testCfg(dir, remote))
	writeFile(t, dir, "rill.yaml", "platform copy\n")
	w := newWriter(t, remote)
	commitForced(t, w, "rill.yaml", "committed through the API\n")
	mustSync(t, b)

	b2 := mustBackend(t, testCfg(dir, remote))
	assertPreserved(t, b2, dir, "rill.yaml", "platform copy\n")
	// A later sync that preserves nothing keeps the record.
	w.commitFiles(map[string]string{"z.yaml": "z\n"}, "more")
	w.push()
	mustSync(t, b2)
	assertPreserved(t, b2, dir, "rill.yaml", "platform copy\n")
}

// A path an interrupted checkout already placed is accepted as done, not
// reported as preserved.
func TestResumedCheckoutAcceptsPlacedFile(t *testing.T) {
	remote, _ := seededRemote(t)
	dir := t.TempDir()
	b := mustBackend(t, testCfg(dir, remote))
	w := newWriter(t, remote)
	w.commitFiles(map[string]string{"added.yaml": "new\n"}, "remote adds")
	w.push()
	writeFile(t, dir, "added.yaml", "new\n") // placed before the crash

	if got := mustSync(t, b); got != "pulled" {
		t.Fatalf("sync = %q", got)
	}
	b.stateMu.Lock()
	p := b.state.LastPreserved
	b.stateMu.Unlock()
	if p != nil {
		t.Errorf("lastPreserved = %+v, want none", p)
	}
}

// Ignore rules apply below subdirectories too, nested .gitignore files
// included: an ignored file in the way is moved aside, not a writer's
// endless block.
func TestIgnoredFileInSubdirectories(t *testing.T) {
	remote, _ := seededRemote(t)
	w := newWriter(t, remote)
	w.commitFiles(map[string]string{"sub/.gitignore": "local.txt\n"}, "nested ignore")
	w.push()
	dir := t.TempDir()
	b := mustBackend(t, writerCfg(dir, remote))
	writeFile(t, dir, "x/y/c.db", "duckdb\n")    // root *.db, two levels down
	writeFile(t, dir, "sub/local.txt", "mine\n") // nested .gitignore

	for _, name := range []string{"x/y/c.db", "sub/local.txt"} {
		ok, err := b.allIgnored(name, false, nil)
		if err != nil || !ok {
			t.Fatalf("allIgnored(%s) = %v, %v; want true", name, ok, err)
		}
	}
	if ok, err := b.allIgnored("sub/other.txt", false, nil); err != nil || ok {
		t.Fatalf("allIgnored(sub/other.txt) = %v, %v; want false", ok, err)
	}

	commitForced(t, w, "x/y/c.db", "from the API\n")
	commitForced(t, w, "sub/local.txt", "from the API\n")
	if got := mustSync(t, b); got != "pulled" {
		t.Fatalf("sync = %q, want pulled (lastError %q)", got, b.state.LastError)
	}
	if got := readFile(t, dir, "x/y/c.db"); got != "from the API\n" {
		t.Errorf("x/y/c.db = %q", got)
	}
}

// A checkout that died half-way must not be committed as the app's edit: a
// later remote revert of a path it had already written stays reverted.
func TestHalfDoneCheckoutIsRolledBackBeforeCommitting(t *testing.T) {
	remote, _ := seededRemote(t)
	w := newWriter(t, remote)
	w.commitFiles(map[string]string{"a.yaml": "base\n"}, "base")
	w.push()
	dir := t.TempDir()
	b := mustBackend(t, writerCfg(dir, remote))
	local := localHead(t, b)

	r1 := w.commitFiles(map[string]string{"a.yaml": "v1\n", "b.yaml": "b\n"}, "R1")
	w.push()
	// The checkout L→R1 wrote a.yaml and died; the app also moved a tracked
	// file aside mid-judgement... (only a.yaml here).
	if err := b.fetch(t.Context(), b.repo); err != nil {
		t.Fatal(err)
	}
	a := b.newAside()
	if err := b.writePendingCheckout(pendingCheckout{From: local.String(), To: r1.String(), Preserved: filepath.ToSlash(a.dir())}); err != nil {
		t.Fatal(err)
	}
	writeFile(t, dir, "a.yaml", "v1\n")

	// The console then reverts a.yaml.
	w.commitFiles(map[string]string{"a.yaml": "base\n"}, "R2: revert")
	w.push()

	b2 := mustBackend(t, writerCfg(dir, remote)) // restart
	if got := mustSync(t, b2); got != "pulled" {
		t.Fatalf("sync = %q, want pulled (lastError %q)", got, b2.state.LastError)
	}
	if got := readRemoteFile(t, remote, "main", "a.yaml"); got != "base\n" {
		t.Errorf("a.yaml on main = %q, want the revert kept", got)
	}
	if got := readFile(t, dir, "a.yaml"); got != "base\n" {
		t.Errorf("a.yaml on disk = %q", got)
	}
	if _, err := os.Stat(filepath.Join(dir, ".git", checkoutFile)); err == nil {
		t.Error("pending checkout record left behind")
	}
}

// A tracked file a dying checkout had moved aside (it may be the app's
// edit) is put back before anything commits.
func TestHalfDoneCheckoutPutsMovedFileBack(t *testing.T) {
	remote, _ := seededRemote(t)
	w := newWriter(t, remote)
	w.commitFiles(map[string]string{"a.yaml": "base\n"}, "base")
	w.push()
	dir := t.TempDir()
	b := mustBackend(t, writerCfg(dir, remote))
	local := localHead(t, b)
	r1 := w.commitFiles(map[string]string{"a.yaml": "v1\n"}, "R1")
	w.push()
	if err := b.fetch(t.Context(), b.repo); err != nil {
		t.Fatal(err)
	}

	a := b.newAside()
	if err := b.writePendingCheckout(pendingCheckout{From: local.String(), To: r1.String(), Preserved: filepath.ToSlash(a.dir())}); err != nil {
		t.Fatal(err)
	}
	writeFile(t, dir, "a.yaml", "app edit\n")
	if _, err := a.move(filepath.Join(dir, "a.yaml"), "a.yaml"); err != nil {
		t.Fatal(err)
	}

	b2 := mustBackend(t, writerCfg(dir, remote))
	if err := b2.finishPendingCheckout(); err != nil {
		t.Fatalf("finishPendingCheckout: %v", err)
	}
	if got := readFile(t, dir, "a.yaml"); got != "app edit\n" {
		t.Fatalf("a.yaml = %q, want the moved edit back", got)
	}
	if got := mustSync(t, b2); got != "conflict" {
		t.Fatalf("sync = %q, want conflict", got)
	}
	b2.stateMu.Lock()
	c := b2.state.LastConflict
	b2.stateMu.Unlock()
	if got := readRemoteFile(t, remote, c.Branch, "a.yaml"); got != "app edit\n" {
		t.Errorf("a.yaml on %s = %q", c.Branch, got)
	}
}

// A crash can keep the synced checkout record and lose the unsynced
// objects it names. Restore and save must still work: the record is
// dropped instead of blocking the pod for good.
func TestPendingCheckoutWithMissingObjectIsDropped(t *testing.T) {
	remote, _ := seededRemote(t)
	dir := t.TempDir()
	b := mustBackend(t, writerCfg(dir, remote))
	writeFile(t, dir, "a.yaml", "v1\n")
	if status := trigger(t, b); status != "created" {
		t.Fatalf("save = %q", status)
	}
	missing := strings.Repeat("ab", 20)
	if err := b.writePendingCheckout(pendingCheckout{From: localHead(t, b).String(), To: missing, Preserved: ".git/x"}); err != nil {
		t.Fatal(err)
	}
	writeFile(t, dir, "a.yaml", "unsaved\n")

	if err := restoreGit(t.Context(), testLogger(), testCfg(dir, remote)); err != nil {
		t.Fatalf("restore: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, ".git", checkoutFile)); err == nil {
		t.Fatal("pending checkout record left behind")
	}
	serve := mustBackend(t, writerCfg(dir, remote))
	if status := trigger(t, serve); status != "created" {
		t.Fatalf("save = %q, want the edit saved", status)
	}
	if got := readRemoteFile(t, remote, "main", "a.yaml"); got != "unsaved\n" {
		t.Errorf("a.yaml on main = %q", got)
	}
}

// The conflict branch goes with every outcome whose checkout already put the
// remote version in place, and with nothing else.
func TestSaveStatusConflictBranch(t *testing.T) {
	c := &gitConflict{Branch: "conflict/main/0123456789ab"}
	for _, tc := range []struct {
		name           string
		res            reconcileResult
		err            error
		status, branch string
	}{
		{"rebased", reconcileResult{Pushed: true}, nil, "created", ""},
		{"conflict", reconcileResult{Pushed: true, Conflict: c}, nil, "conflict", c.Branch},
		{"conflict, push failed", reconcileResult{Conflict: c}, nil, "remote_changed", c.Branch},
		{"push failed", reconcileResult{}, nil, "remote_changed", ""},
		{"blocked", reconcileResult{}, errBlocked{errors.New("x")}, "remote_changed", ""},
		{"locked", reconcileResult{}, errIndexLocked, "busy", ""},
	} {
		status, branch, err := saveStatus(tc.res, tc.err)
		if err != nil || status != tc.status || branch != tc.branch {
			t.Errorf("%s: got (%q, %q, %v), want (%q, %q)", tc.name, status, branch, err, tc.status, tc.branch)
		}
	}
	if _, _, err := saveStatus(reconcileResult{}, errors.New("boom")); err == nil {
		t.Error("a plain error must be returned")
	}
}
