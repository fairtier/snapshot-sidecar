package main

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	git "github.com/go-git/go-git/v6"
	gitconfig "github.com/go-git/go-git/v6/config"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/object"
)

// The tests run against local bare repositories — go-git v6's file transport
// is pure Go (in-process upload/receive-pack), so no git binary and no Gitea
// are needed in CI.

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func testCfg(projectDir, remote string) envConfig {
	return envConfig{
		Backend:        backendGit,
		ProjectDir:     projectDir,
		GitRemoteURL:   remote,
		GitBranch:      "main",
		GitToken:       "test-token",
		GitAuthorName:  "Test",
		GitAuthorEmail: "test@example.com",
	}
}

func bareRemote(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	_, err := git.PlainInit(dir, true,
		git.WithDefaultBranch(plumbing.NewBranchReferenceName("main")))
	if err != nil {
		t.Fatalf("init bare remote: %v", err)
	}
	return dir
}

// writer is an independent clone used to seed/mutate the remote, standing in
// for the seed Job or a human editing in the Gitea UI.
type writer struct {
	t    *testing.T
	dir  string
	repo *git.Repository
}

func newWriter(t *testing.T, remote string) *writer {
	t.Helper()
	dir := t.TempDir()
	repo, err := git.PlainClone(dir, &git.CloneOptions{
		URL:            remote,
		ReferenceName:  plumbing.NewBranchReferenceName("main"),
		AllowEmptyRepo: true,
	})
	if err != nil {
		t.Fatalf("clone remote: %v", err)
	}
	// Empty-repo clones ignore ReferenceName and leave HEAD at the default
	// branch (master) — pin it to main so pushes create refs/heads/main.
	err = repo.Storer.SetReference(plumbing.NewSymbolicReference(
		plumbing.HEAD, plumbing.NewBranchReferenceName("main")))
	if err != nil {
		t.Fatalf("set HEAD: %v", err)
	}
	return &writer{t: t, dir: dir, repo: repo}
}

func (w *writer) commitFiles(files map[string]string, msg string) plumbing.Hash {
	w.t.Helper()
	wt, err := w.repo.Worktree()
	if err != nil {
		w.t.Fatalf("worktree: %v", err)
	}
	for name, content := range files {
		path := filepath.Join(w.dir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			w.t.Fatalf("mkdir: %v", err)
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			w.t.Fatalf("write %s: %v", name, err)
		}
	}
	if err := wt.AddWithOptions(&git.AddOptions{All: true}); err != nil {
		w.t.Fatalf("add: %v", err)
	}
	hash, err := wt.Commit(msg, &git.CommitOptions{
		Author: &object.Signature{Name: "Writer", Email: "writer@example.com"},
	})
	if err != nil {
		w.t.Fatalf("commit: %v", err)
	}
	return hash
}

func (w *writer) push() {
	w.t.Helper()
	if err := w.repo.Push(&git.PushOptions{}); err != nil {
		w.t.Fatalf("push: %v", err)
	}
}

// seededRemote is a remote in the state the fairtier.com rill seed Job leaves
// it: README + .gitignore covering the platform-managed and scratch files.
func seededRemote(t *testing.T) (remote string, head plumbing.Hash) {
	t.Helper()
	remote = bareRemote(t)
	w := newWriter(t, remote)
	head = w.commitFiles(map[string]string{
		"README.md":  "# project\n",
		".gitignore": "/rill.yaml\n/duckdb.yaml\n/.env\ntmp/\n.rill*\n*.db\n*.db.*\n..*\n",
	}, "seed: README + .gitignore")
	w.push()
	return remote, head
}

// scatterLocalJunk populates a project dir the way the box PVC looks before
// adoption: ConfigMap-copied platform files + Rill scratch, all gitignored.
func scatterLocalJunk(t *testing.T, dir string) {
	t.Helper()
	files := map[string]string{
		"rill.yaml":   "title: x\n",
		"duckdb.yaml": "type: connector\n",
		".env":        "SECRET=1\n",
		"tmp/scratch": "junk\n",
		"..data/x":    "configmap mount metadata\n",
	}
	for name, content := range files {
		path := filepath.Join(dir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatalf("mkdir: %v", err)
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}
}

func remoteHead(t *testing.T, remote string) plumbing.Hash {
	t.Helper()
	repo, err := git.PlainOpen(remote)
	if err != nil {
		t.Fatalf("open remote: %v", err)
	}
	ref, err := repo.Reference(plumbing.NewBranchReferenceName("main"), true)
	if err != nil {
		t.Fatalf("remote main: %v", err)
	}
	return ref.Hash()
}

// setRemoteHead force-moves the bare remote's main — simulating an operator
// resetting the branch to make the box's push fast-forwardable again.
func setRemoteHead(t *testing.T, remote string, hash plumbing.Hash) {
	t.Helper()
	repo, err := git.PlainOpen(remote)
	if err != nil {
		t.Fatalf("open remote: %v", err)
	}
	err = repo.Storer.SetReference(
		plumbing.NewHashReference(plumbing.NewBranchReferenceName("main"), hash))
	if err != nil {
		t.Fatalf("set remote main: %v", err)
	}
}

func mustBackend(t *testing.T, cfg envConfig) *gitBackend {
	t.Helper()
	b, err := newGitBackend(t.Context(), testLogger(), cfg)
	if err != nil {
		t.Fatalf("newGitBackend: %v", err)
	}
	return b
}

func trigger(t *testing.T, b *gitBackend) string {
	t.Helper()
	resp, err := b.save(t.Context())
	if err != nil {
		t.Fatalf("save: %v", err)
	}
	return resp.GetStatus()
}

// ── adopt ────────────────────────────────────────────────────────────────────

func TestAdoptEmptyRemote(t *testing.T) {
	remote := bareRemote(t)
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "d1.yaml"), []byte("a: 1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, ".env"), []byte("SECRET=1\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	b := mustBackend(t, testCfg(dir, remote))

	// Initial import must be pushed…
	head := remoteHead(t, remote)
	commit, err := b.repo.CommitObject(head)
	if err != nil {
		t.Fatalf("remote commit: %v", err)
	}
	tree, err := commit.Tree()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tree.File("d1.yaml"); err != nil {
		t.Errorf("d1.yaml missing from initial import: %v", err)
	}
	if _, err := tree.File(".gitignore"); err != nil {
		t.Errorf(".gitignore missing from initial import: %v", err)
	}
	// …and the default .gitignore must have kept .env out.
	if _, err := tree.File(".env"); err == nil {
		t.Error(".env was committed — default .gitignore not applied")
	}

	if state := b.refreshState(); state != "in-sync" {
		t.Errorf("state = %q, want in-sync", state)
	}
}

func TestAdoptSeededRemoteOverExistingFiles(t *testing.T) {
	// The fokume migration case: PVC holds ConfigMap-copied platform files
	// and scratch — all matched by the seeded .gitignore.
	remote, seedHead := seededRemote(t)
	dir := t.TempDir()
	scatterLocalJunk(t, dir)

	b := mustBackend(t, testCfg(dir, remote))

	// Remote files materialized on disk.
	for _, name := range []string{"README.md", ".gitignore"} {
		if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
			t.Errorf("%s not materialized: %v", name, err)
		}
	}
	// Local files untouched.
	if _, err := os.Stat(filepath.Join(dir, "rill.yaml")); err != nil {
		t.Errorf("rill.yaml lost during adoption: %v", err)
	}

	// No commit was created; tree is clean because the junk is ignored.
	headRef, err := b.repo.Head()
	if err != nil {
		t.Fatal(err)
	}
	if headRef.Hash() != seedHead {
		t.Errorf("adoption created a commit: head %s != seed %s", headRef.Hash(), seedHead)
	}
	if state := b.refreshState(); state != "in-sync" {
		t.Errorf("state = %q, want in-sync", state)
	}
}

func TestAdoptDoesNotOverwriteLocalContent(t *testing.T) {
	remote, _ := seededRemote(t)
	dir := t.TempDir()
	// A local README differing from the remote one must survive adoption…
	if err := os.WriteFile(filepath.Join(dir, "README.md"), []byte("local edit\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	b := mustBackend(t, testCfg(dir, remote))

	data, err := os.ReadFile(filepath.Join(dir, "README.md"))
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "local edit\n" {
		t.Errorf("local README overwritten: %q", data)
	}
	// …showing up as an uncommitted modification (dirty), not divergence.
	if state := b.refreshState(); state != "dirty" {
		t.Errorf("state = %q, want dirty", state)
	}

	// The next save commits it and fast-forwards the remote.
	if status := trigger(t, b); status != "created" {
		t.Fatalf("save status = %q, want created", status)
	}
	if state := b.refreshState(); state != "in-sync" {
		t.Errorf("state after save = %q, want in-sync", state)
	}
}

// ── save ─────────────────────────────────────────────────────────────────────

func TestSavePushesAndDeduplicates(t *testing.T) {
	remote, _ := seededRemote(t)
	dir := t.TempDir()
	b := mustBackend(t, testCfg(dir, remote))

	if status := trigger(t, b); status != "unchanged" {
		t.Fatalf("clean-tree save = %q, want unchanged", status)
	}

	if err := os.MkdirAll(filepath.Join(dir, "models"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "models/m.sql"), []byte("select 1\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	if status := trigger(t, b); status != "created" {
		t.Fatalf("dirty save = %q, want created", status)
	}

	// The commit reached the remote.
	commit, err := b.repo.CommitObject(remoteHead(t, remote))
	if err != nil {
		t.Fatal(err)
	}
	tree, err := commit.Tree()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tree.File("models/m.sql"); err != nil {
		t.Errorf("models/m.sql not on remote: %v", err)
	}

	if status := trigger(t, b); status != "unchanged" {
		t.Fatalf("repeat save = %q, want unchanged", status)
	}
}

func TestSaveIgnoredOnlyChangesAreUnchanged(t *testing.T) {
	remote, _ := seededRemote(t)
	dir := t.TempDir()
	b := mustBackend(t, testCfg(dir, remote))

	scatterLocalJunk(t, dir) // all gitignored

	if status := trigger(t, b); status != "unchanged" {
		t.Fatalf("ignored-only save = %q, want unchanged", status)
	}
}

func TestSaveRemoteChangedAndRetry(t *testing.T) {
	remote, seedHead := seededRemote(t)
	dir := t.TempDir()
	b := mustBackend(t, testCfg(dir, remote))

	// Someone pushes while we edit locally.
	w := newWriter(t, remote)
	w.commitFiles(map[string]string{"remote.txt": "r\n"}, "remote edit")
	w.push()
	if err := os.WriteFile(filepath.Join(dir, "local.txt"), []byte("l\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	if status := trigger(t, b); status != "remote_changed" {
		t.Fatalf("save = %q, want remote_changed", status)
	}
	// The local commit exists and is durable…
	headRef, err := b.repo.Head()
	if err != nil {
		t.Fatal(err)
	}
	if headRef.Hash() == seedHead {
		t.Error("local commit missing after remote_changed")
	}

	// …sync refuses to touch a diverged tree…
	if err := b.syncOnce(t.Context()); err != nil {
		t.Fatalf("syncOnce: %v", err)
	}
	if state := b.refreshState(); state != "diverged" {
		t.Errorf("state = %q, want diverged", state)
	}
	if _, err := os.Stat(filepath.Join(dir, "remote.txt")); err == nil {
		t.Error("diverged sync pulled remote.txt — it must not")
	}

	// …until an operator makes the push fast-forwardable again; a repeated
	// save is the retry path.
	setRemoteHead(t, remote, seedHead)
	if status := trigger(t, b); status != "created" {
		t.Fatalf("retry save = %q, want created", status)
	}
	if got := remoteHead(t, remote); got != headRef.Hash() {
		t.Errorf("remote head = %s, want %s", got, headRef.Hash())
	}
}

// ── sync ─────────────────────────────────────────────────────────────────────

func TestSyncFastForwards(t *testing.T) {
	remote, _ := seededRemote(t)
	dir := t.TempDir()
	b := mustBackend(t, testCfg(dir, remote))

	w := newWriter(t, remote)
	w.commitFiles(map[string]string{"dashboards/d.yaml": "d: 1\n"}, "remote edit")
	w.push()

	if err := b.syncOnce(t.Context()); err != nil {
		t.Fatalf("syncOnce: %v", err)
	}

	data, err := os.ReadFile(filepath.Join(dir, "dashboards/d.yaml"))
	if err != nil {
		t.Fatalf("pulled file missing: %v", err)
	}
	if string(data) != "d: 1\n" {
		t.Errorf("pulled content = %q", data)
	}
	if state := b.refreshState(); state != "in-sync" {
		t.Errorf("state = %q, want in-sync", state)
	}
}

func TestSyncSkipsDirtyTree(t *testing.T) {
	remote, _ := seededRemote(t)
	dir := t.TempDir()
	b := mustBackend(t, testCfg(dir, remote))

	if err := os.WriteFile(filepath.Join(dir, "wip.txt"), []byte("wip\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	w := newWriter(t, remote)
	w.commitFiles(map[string]string{"remote.txt": "r\n"}, "remote edit")
	w.push()

	if err := b.syncOnce(t.Context()); err != nil {
		t.Fatalf("syncOnce: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "remote.txt")); err == nil {
		t.Error("dirty sync pulled remote.txt — it must not")
	}
	if state := b.refreshState(); state != "dirty" {
		t.Errorf("state = %q, want dirty", state)
	}
}

// ── list ─────────────────────────────────────────────────────────────────────

func TestListSnapshotsMarksUnpushed(t *testing.T) {
	remote, _ := seededRemote(t)
	dir := t.TempDir()
	b := mustBackend(t, testCfg(dir, remote))

	// One unpushed local commit on top of the seed.
	if err := os.WriteFile(filepath.Join(dir, "x.txt"), []byte("x\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	w := newWriter(t, remote)
	w.commitFiles(map[string]string{"remote.txt": "r\n"}, "remote edit")
	w.push()
	if status := trigger(t, b); status != "remote_changed" {
		t.Fatalf("save = %q, want remote_changed", status)
	}

	resp, err := b.ListSnapshots(context.Background(), nil)
	if err != nil {
		t.Fatalf("ListSnapshots: %v", err)
	}
	snaps := resp.Msg.GetSnapshots()
	if len(snaps) != 2 {
		t.Fatalf("got %d snapshots, want 2 (local save + seed)", len(snaps))
	}
	// Newest first: the local, unpushed commit.
	if got := snaps[0].GetKey(); got != "main@"+shortHash(snaps[0].GetHash())+" (unpushed)" {
		t.Errorf("snapshot[0].key = %q, want unpushed marker", got)
	}
	// The seed commit exists on the remote (remote's history diverged, but
	// the seed is still its ancestor — from this clone's view it is pushed).
	if got := snaps[1].GetKey(); got != "main@"+shortHash(snaps[1].GetHash()) {
		t.Errorf("snapshot[1].key = %q, want no unpushed marker", got)
	}
}

// ── restore ──────────────────────────────────────────────────────────────────

// halfAdopt leaves dir the way a restore leaves it when the git server is not
// answering yet: adoption initialises .git and stops at its first fetch. The
// returned remote path does not exist until the test creates it.
func halfAdopt(t *testing.T, dir string) (cfg envConfig, remote string) {
	t.Helper()
	remote = filepath.Join(t.TempDir(), "remote.git")
	cfg = testCfg(dir, remote)
	if _, err := newGitBackend(t.Context(), testLogger(), cfg); err == nil {
		t.Fatal("newGitBackend succeeded against a missing remote")
	}
	if _, err := os.Stat(filepath.Join(dir, ".git")); err != nil {
		t.Fatalf("expected a half-adopted .git: %v", err)
	}
	return cfg, remote
}

func initBare(t *testing.T, path string) {
	t.Helper()
	if _, err := git.PlainInit(path, true,
		git.WithDefaultBranch(plumbing.NewBranchReferenceName("main"))); err != nil {
		t.Fatalf("init bare remote: %v", err)
	}
}

func assertNoMarker(t *testing.T, dir string) {
	t.Helper()
	if _, err := os.Stat(filepath.Join(dir, ".git", adoptingMarker)); err == nil {
		t.Error("adoption marker still present after a completed adoption")
	}
}

// A retry that finds the unborn .git of a failed first adoption next to a
// remote with commits finishes the adoption instead of starting the app on
// an empty project — and keeps the local files.
func TestRestoreResumesUnbornBranchNextToSeededRemote(t *testing.T) {
	dir := t.TempDir()
	cfg, remote := halfAdopt(t, dir)
	if err := os.WriteFile(filepath.Join(dir, "local.txt"), []byte("mine\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	initBare(t, remote)
	w := newWriter(t, remote)
	head := w.commitFiles(map[string]string{"README.md": "# project\n"}, "seed")
	w.push()

	if err := restoreGit(t.Context(), testLogger(), cfg); err != nil {
		t.Fatalf("restoreGit: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "README.md")); err != nil {
		t.Errorf("README.md not materialized: %v", err)
	}
	if data, err := os.ReadFile(filepath.Join(dir, "local.txt")); err != nil || string(data) != "mine\n" {
		t.Errorf("local.txt not kept: %q, %v", data, err)
	}
	assertNoMarker(t, dir)

	b := mustBackend(t, cfg)
	headRef, err := b.repo.Head()
	if err != nil {
		t.Fatal(err)
	}
	if headRef.Hash() != head {
		t.Errorf("head = %s, want the remote commit %s", headRef.Hash(), head)
	}
	// local.txt is untracked: dirty, committed by the next save — a fast-forward.
	if state := b.refreshState(); state != "dirty" {
		t.Errorf("state = %q, want dirty", state)
	}
	if status := trigger(t, b); status != "created" {
		t.Errorf("save = %q, want created", status)
	}
}

// While the remote still cannot be reached, a half-adopted volume keeps
// failing restore: there is nothing to finish the adoption from.
func TestRestoreFailsOnUnbornBranchWhileRemoteUnreachable(t *testing.T) {
	dir := t.TempDir()
	cfg, _ := halfAdopt(t, dir)

	if err := restoreGit(t.Context(), testLogger(), cfg); err == nil {
		t.Fatal("restoreGit succeeded with an unborn branch and no reachable remote")
	}
	repo, err := git.PlainOpen(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Head(); err == nil {
		t.Error("branch has a commit although nothing could be adopted")
	}
}

// A half-adopted .git next to a remote that exists but is empty used to
// fail every restore with "remote repository is empty". The retry now does
// the initial import.
func TestRestoreHalfAdoptedNextToEmptyRemote(t *testing.T) {
	dir := t.TempDir()
	cfg, remote := halfAdopt(t, dir)
	if err := os.WriteFile(filepath.Join(dir, "d1.yaml"), []byte("a: 1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	initBare(t, remote) // exists, no commits

	if err := restoreGit(t.Context(), testLogger(), cfg); err != nil {
		t.Fatalf("restoreGit: %v", err)
	}
	assertNoMarker(t, dir)

	commit, err := git.PlainOpen(remote)
	if err != nil {
		t.Fatal(err)
	}
	c, err := commit.CommitObject(remoteHead(t, remote))
	if err != nil {
		t.Fatalf("initial import not pushed: %v", err)
	}
	tree, err := c.Tree()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tree.File("d1.yaml"); err != nil {
		t.Errorf("d1.yaml missing from initial import: %v", err)
	}
	if state := mustBackend(t, cfg).refreshState(); state != "in-sync" {
		t.Errorf("state = %q, want in-sync", state)
	}
}

// A fully adopted volume whose git server was recreated empty (volume
// restored, server not) restores, and the next save pushes the project back
// instead of comparing against the stale remote-tracking branch.
func TestRestoreAdoptedVolumeNextToRecreatedEmptyRemote(t *testing.T) {
	remote, _ := seededRemote(t)
	dir := t.TempDir()
	cfg := testCfg(dir, remote)
	b := mustBackend(t, cfg)
	if err := os.WriteFile(filepath.Join(dir, "m.sql"), []byte("select 1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if status := trigger(t, b); status != "created" {
		t.Fatalf("save = %q, want created", status)
	}
	headRef, err := b.repo.Head()
	if err != nil {
		t.Fatal(err)
	}

	if err := os.RemoveAll(remote); err != nil {
		t.Fatal(err)
	}
	initBare(t, remote)

	if err := restoreGit(t.Context(), testLogger(), cfg); err != nil {
		t.Fatalf("restoreGit: %v", err)
	}
	b = mustBackend(t, cfg)
	if state := b.refreshState(); state != "ahead" {
		t.Errorf("state = %q, want ahead", state)
	}
	if status := trigger(t, b); status != "created" {
		t.Fatalf("save = %q, want created", status)
	}
	if got := remoteHead(t, remote); got != headRef.Hash() {
		t.Errorf("remote head = %s, want %s", got, headRef.Hash())
	}
	if state := b.refreshState(); state != "in-sync" {
		t.Errorf("state after save = %q, want in-sync", state)
	}
}

// A volume left by a version without the adoption marker, which died after
// pointing the branch at the remote commit but before loading the index:
// HEAD has a commit, there is no index, the tree files are missing. It must
// not be read as the customer deleting every file — and, with no marker to
// prove the app never ran, not be resumed either: restore fails loudly.
func TestRestoreRefusesLegacyAdoptionWithoutIndex(t *testing.T) {
	remote, seedHead := seededRemote(t)
	dir := t.TempDir()
	repo, err := git.PlainInit(dir, false,
		git.WithDefaultBranch(plumbing.NewBranchReferenceName("main")))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.CreateRemote(&gitconfig.RemoteConfig{Name: defaultRemote, URLs: []string{remote}}); err != nil {
		t.Fatal(err)
	}
	if err := repo.Fetch(&git.FetchOptions{RemoteName: defaultRemote}); err != nil {
		t.Fatal(err)
	}
	if err := repo.Storer.SetReference(
		plumbing.NewHashReference(plumbing.NewBranchReferenceName("main"), seedHead)); err != nil {
		t.Fatal(err)
	}

	cfg := testCfg(dir, remote)
	err = restoreGit(t.Context(), testLogger(), cfg)
	if err == nil {
		t.Fatal("restoreGit resumed a legacy adoption without an index")
	}
	if !strings.Contains(err.Error(), "no index") || !strings.Contains(err.Error(), "README") {
		t.Errorf("error %q should say there is no index and point at the README", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "README.md")); err == nil {
		t.Error("README.md materialized although the adoption was refused")
	}
}

// classify's unborn branch next to a remote without our branch has nothing to
// compare and reports in-sync (the other in-sync case, head == remote, is
// covered by the adopt tests).
func TestClassifyUnbornNextToEmptyRemoteIsInSync(t *testing.T) {
	dir := t.TempDir()
	repo, err := git.PlainInit(dir, false,
		git.WithDefaultBranch(plumbing.NewBranchReferenceName("main")))
	if err != nil {
		t.Fatal(err)
	}
	wt, err := repo.Worktree()
	if err != nil {
		t.Fatal(err)
	}
	b := &gitBackend{logger: testLogger(), cfg: testCfg(dir, bareRemote(t)), repo: repo, wt: wt}

	state, head, remote := b.classify()
	if state != "in-sync" || head != "" || remote != "" {
		t.Errorf("classify = (%q, %q, %q), want (in-sync, \"\", \"\")", state, head, remote)
	}
}

// TestRestoreResumesInterruptedAdoption reproduces an adoption that dies
// inside materializeMissing (here: a local file named like a tree directory,
// standing in for a full disk). The retry must finish the adoption, not
// report the missing remote files as the customer's deletions.
func TestRestoreResumesInterruptedAdoption(t *testing.T) {
	remote := bareRemote(t)
	w := newWriter(t, remote)
	w.commitFiles(map[string]string{
		"a.txt":        "a\n",
		"models/m.sql": "select 1\n",
		"z.txt":        "z\n",
	}, "seed")
	w.push()

	dir := t.TempDir()
	blocker := filepath.Join(dir, "models")
	if err := os.WriteFile(blocker, []byte("in the way\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg := testCfg(dir, remote)

	if err := restoreGit(t.Context(), testLogger(), cfg); err == nil {
		t.Fatal("first restore succeeded although materializing models/m.sql must fail")
	}
	// Still blocked: the retry resumes, fails again, and does not exit 0 on
	// a partial tree.
	if err := restoreGit(t.Context(), testLogger(), cfg); err == nil {
		t.Fatal("retry restore succeeded on a partial tree")
	}
	if _, err := os.Stat(filepath.Join(dir, ".git", adoptingMarker)); err != nil {
		t.Errorf("adoption marker gone while adoption is incomplete: %v", err)
	}
	if err := os.Remove(blocker); err != nil {
		t.Fatal(err)
	}

	if err := restoreGit(t.Context(), testLogger(), cfg); err != nil {
		t.Fatalf("retry restore: %v", err)
	}
	for _, name := range []string{"a.txt", "models/m.sql", "z.txt"} {
		if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
			t.Errorf("%s missing after the resumed adoption: %v", name, err)
		}
	}
	assertNoMarker(t, dir)
	b := mustBackend(t, cfg)
	if state := b.refreshState(); state != "in-sync" {
		t.Errorf("state = %q, want in-sync", state)
	}
}

// legacyHalfAdopt leaves dir the way a version without the adoption marker
// left a restore that failed at its first fetch: .git with origin and an
// unborn branch, no marker.
func legacyHalfAdopt(t *testing.T, dir, remote string) {
	t.Helper()
	repo, err := git.PlainInit(dir, false,
		git.WithDefaultBranch(plumbing.NewBranchReferenceName("main")))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.CreateRemote(&gitconfig.RemoteConfig{Name: defaultRemote, URLs: []string{remote}}); err != nil {
		t.Fatal(err)
	}
}

// On a legacy half-adopted volume the app may already have run on the empty
// project and written its own scaffold. Resuming would keep that scaffold as
// a local modification and the next save would push it over the customer's
// project as a fast-forward — so restore must refuse and point at the manual
// procedure instead, leaving the branch unborn.
func TestRestoreRefusesLegacyUnbornBranchNextToSeededRemote(t *testing.T) {
	remote := bareRemote(t)
	w := newWriter(t, remote)
	head := w.commitFiles(map[string]string{"rill.yaml": "customer\n"}, "customer project")
	w.push()

	dir := t.TempDir()
	legacyHalfAdopt(t, dir, remote)
	if err := os.WriteFile(filepath.Join(dir, "rill.yaml"), []byte("scaffold\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	err := restoreGit(t.Context(), testLogger(), testCfg(dir, remote))
	if err == nil {
		t.Fatal("restoreGit resumed a legacy half-adopted volume next to a seeded remote")
	}
	if !strings.Contains(err.Error(), head.String()) || !strings.Contains(err.Error(), "README") {
		t.Errorf("error %q should name the remote commit %s and point at the README", err, head)
	}
	if got := remoteHead(t, remote); got != head {
		t.Errorf("remote moved to %s", got)
	}
	repo, err := git.PlainOpen(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Head(); err == nil {
		t.Error("branch was pointed at the remote although the adoption was refused")
	}
	if data, _ := os.ReadFile(filepath.Join(dir, "rill.yaml")); string(data) != "scaffold\n" {
		t.Errorf("local rill.yaml changed: %q", data)
	}
}

// A legacy unborn .git next to an EMPTY remote has no customer project to
// overwrite: it is finished with the initial import, as a fresh adoption is.
func TestRestoreLegacyUnbornBranchNextToEmptyRemote(t *testing.T) {
	remote := bareRemote(t)
	dir := t.TempDir()
	legacyHalfAdopt(t, dir, remote)
	if err := os.WriteFile(filepath.Join(dir, "d1.yaml"), []byte("a: 1\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	if err := restoreGit(t.Context(), testLogger(), testCfg(dir, remote)); err != nil {
		t.Fatalf("restoreGit: %v", err)
	}
	if state := mustBackend(t, testCfg(dir, remote)).refreshState(); state != "in-sync" {
		t.Errorf("state = %q, want in-sync", state)
	}
}

// A branch deleted on a remote that still has other branches must not leave
// a stale remote-tracking branch behind, or save reports "unchanged" forever
// and never pushes the project back.
func TestSyncPrunesDeletedRemoteBranch(t *testing.T) {
	remote, seedHead := seededRemote(t)
	dir := t.TempDir()
	cfg := testCfg(dir, remote)
	b := mustBackend(t, cfg)

	rrepo, err := git.PlainOpen(remote)
	if err != nil {
		t.Fatal(err)
	}
	if err := rrepo.Storer.SetReference(
		plumbing.NewHashReference(plumbing.NewBranchReferenceName("other"), seedHead)); err != nil {
		t.Fatal(err)
	}
	if err := rrepo.Storer.RemoveReference(plumbing.NewBranchReferenceName("main")); err != nil {
		t.Fatal(err)
	}

	if err := b.syncOnce(t.Context()); err != nil {
		t.Fatalf("syncOnce: %v", err)
	}
	if state := b.refreshState(); state != "ahead" {
		t.Errorf("state = %q, want ahead", state)
	}
	if status := trigger(t, b); status != "created" {
		t.Fatalf("save = %q, want created", status)
	}
	if got := remoteHead(t, remote); got != seedHead {
		t.Errorf("remote main = %s, want %s", got, seedHead)
	}
}
