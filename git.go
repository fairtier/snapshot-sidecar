package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect"
	git "github.com/go-git/go-git/v6"
	gitconfig "github.com/go-git/go-git/v6/config"
	"github.com/go-git/go-git/v6/plumbing"
	gitclient "github.com/go-git/go-git/v6/plumbing/client"
	"github.com/go-git/go-git/v6/plumbing/object"
	"github.com/go-git/go-git/v6/plumbing/transport"
	githttp "github.com/go-git/go-git/v6/plumbing/transport/http"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	snapshotv1 "github.com/fairtier/snapshot-sidecar/proto/snapshot/v1"
)

// The git backend treats the project directory as a working clone of a
// remote (e.g. a per-box Gitea repo) that other writers commit to as well.
// "Snapshot" maps onto git verbs:
//
//   - save (TriggerSnapshot / autosave / SIGTERM): commit the dirty working
//     tree, then a PLAIN push. If the remote moved, fetch and reconcile
//     (gitmerge.go): replay the local commits onto the remote head, push.
//   - sync (SYNC_INTERVAL loop): fetch; when the remote moved, reconcile. A
//     writer (AUTOSAVE_INTERVAL set) first commits its dirty tree, so remote
//     edits reach the working tree within one interval instead of waiting
//     for the next autosave. A reader never commits; it pulls around its
//     local edits as long as they touch other paths.
//
// Never force, never a merge commit, never lose either side: when both sides
// changed the same path, the local side is pushed to a conflict branch first,
// then the remote version is kept on the tracked branch (README "Conflict
// rule"), and the conflict is reported in GET /debug/sync-status.
//
// defaultRemote is the only remote the backend ever talks to.
const defaultRemote = "origin"

// defaultGitignore seeds the ignore list when the backend has to create the
// very first commit itself (empty remote — normally the repo seeder has
// already pushed a .gitignore, see the fairtier.com rill seed Job).
const defaultGitignore = ".env\ntmp/\n*.db\n*.db.*\n..*\n"

// listSnapshotsLimit caps how many commits ListSnapshots walks.
const listSnapshotsLimit = 50

var _ backend = (*gitBackend)(nil)

type gitBackend struct {
	logger *slog.Logger
	cfg    envConfig
	repo   *git.Repository
	wt     *git.Worktree
	// clientOpts carry HTTP basic auth (token) in-process for every remote
	// operation — the credential never lands in .git/config on the volume.
	clientOpts []gitclient.Option

	// writer: AUTOSAVE_INTERVAL is set, so this instance publishes its
	// edits — sync may commit the dirty tree to reconcile it with the remote.
	// A reader (viewer replica, pull-only checkout, the restore init
	// container) never commits on its own.
	writer bool
	// restoring: this is the restore init container. It runs without
	// AUTOSAVE_INTERVAL even on a writer's volume, so it never commits — but
	// it never moves local work aside either (keepsLocal): an edit the app
	// left uncommitted when it died is serve's to commit.
	restoring bool

	// preservedLog is the persisted record of what checkouts moved aside
	// (guarded by stateMu).
	preservedLog []gitPreserved

	busyMu sync.Mutex // prevents concurrent saves/syncs

	stateMu sync.Mutex
	state   gitSyncState
}

// gitSyncState is what GET /debug/sync-status returns.
type gitSyncState struct {
	// State: in-sync | dirty | ahead | behind | diverged | unborn
	State      string `json:"state"`
	Head       string `json:"head,omitempty"`
	RemoteHead string `json:"remoteHead,omitempty"`
	LastError  string `json:"lastError,omitempty"`
	LastFetch  string `json:"lastFetch,omitempty"`
	LastSave   string `json:"lastSave,omitempty"`
	LastPull   string `json:"lastPull,omitempty"`
	// LastSyncResult is the outcome of the last sync: up-to-date | pulled |
	// rebased | conflict | blocked | skipped.
	LastSyncResult string `json:"lastSyncResult,omitempty"`
	// LastConflict is the last time both sides changed the same path, kept
	// across restarts. It is history, not state: the branch it names holds
	// the local side, the tracked branch the remote side.
	LastConflict *gitConflict `json:"lastConflict,omitempty"`
	// LastPreserved is the last time a sync moved content git does not track
	// out of the way of the remote version (see README "Sync").
	LastPreserved *gitPreserved `json:"lastPreserved,omitempty"`
}

func newGitBackend(ctx context.Context, logger *slog.Logger, cfg envConfig) (*gitBackend, error) {
	username := cfg.GitUsername
	if username == "" {
		// Gitea/GitHub accept any non-empty username with a token password.
		username = "git"
	}
	b := &gitBackend{
		logger: logger,
		cfg:    cfg,
		writer: cfg.AutosaveInterval > 0,
		clientOpts: []gitclient.Option{
			gitclient.WithHTTPAuth(&githttp.BasicAuth{
				Username: username,
				Password: cfg.GitToken,
			}),
		},
	}

	repo, err := openRepo(cfg.ProjectDir)
	switch {
	case err == nil:
		if err := b.ensureRemote(repo); err != nil {
			return nil, err
		}
		if reason := b.adoptionPending(repo); reason != "" {
			b.logger.Warn("adoption did not complete", "reason", reason)
			if err := b.finishAdoption(ctx, repo, reason); err != nil {
				return nil, err
			}
		}
	case errors.Is(err, git.ErrRepositoryNotExists):
		if _, err := b.adopt(ctx); err != nil {
			return nil, err
		}
		// Reopen through openRepo: the handle adopt made writes the
		// index in place.
		if repo, err = openRepo(cfg.ProjectDir); err != nil {
			return nil, fmt.Errorf("open adopted repository: %w", err)
		}
	default:
		return nil, fmt.Errorf("open repository: %w", err)
	}

	wt, err := repo.Worktree()
	if err != nil {
		return nil, fmt.Errorf("worktree: %w", err)
	}

	b.repo, b.wt = repo, wt
	b.loadConflict()
	b.loadPreserved()
	b.cleanTmp()

	// snapshot.git.state is sampled from the live classifier. classify() is
	// local-only (refs + worktree status), so collection stays cheap; skip it
	// while a save/sync holds the lock rather than blocking the collector.
	if err := tel.observeGitState(func() string {
		if !b.busyMu.TryLock() {
			b.stateMu.Lock()
			defer b.stateMu.Unlock()
			return b.state.State
		}
		defer b.busyMu.Unlock()
		return b.refreshState()
	}); err != nil {
		return nil, fmt.Errorf("register git state gauge: %w", err)
	}

	return b, nil
}

// ensureRemote forces origin's URL to GIT_REMOTE_URL so day-2 URL changes
// converge on the next boot.
func (b *gitBackend) ensureRemote(repo *git.Repository) error {
	cfg, err := repo.Config()
	if err != nil {
		return fmt.Errorf("read repo config: %w", err)
	}
	remote, ok := cfg.Remotes[defaultRemote]
	if ok && len(remote.URLs) == 1 && remote.URLs[0] == b.cfg.GitRemoteURL {
		return nil
	}
	if !ok {
		cfg.Remotes[defaultRemote] = &gitconfig.RemoteConfig{Name: defaultRemote}
	}
	cfg.Remotes[defaultRemote].URLs = []string{b.cfg.GitRemoteURL}
	if err := repo.SetConfig(cfg); err != nil {
		return fmt.Errorf("set remote url: %w", err)
	}
	b.logger.Info("remote url updated", "url", b.cfg.GitRemoteURL)
	return nil
}

// adoptingMarker is created inside .git right after `git init` and removed
// only once adoption has finished every step. While it exists the adoption is
// incomplete, and the next open resumes it instead of reading files that were
// never materialized as the customer's deletions.
const adoptingMarker = "snapshot-sidecar-adopting"

// adopt turns a plain (possibly non-empty) project directory into a clone of
// the remote WITHOUT ever discarding a local file:
//
//   - remote branch exists: point HEAD/branch/index at the remote commit and
//     materialize only the tree files MISSING on disk. Files that already
//     exist locally with different content become uncommitted modifications
//     for the next save — adoption itself never creates divergence.
//   - remote empty: commit whatever is present (plus a default .gitignore)
//     and push the initial import.
func (b *gitBackend) adopt(ctx context.Context) (*git.Repository, error) {
	branchRef := plumbing.NewBranchReferenceName(b.cfg.GitBranch)

	repo, err := git.PlainInit(b.cfg.ProjectDir, false, git.WithDefaultBranch(branchRef))
	if err != nil {
		return nil, fmt.Errorf("init repository: %w", err)
	}
	if err := os.WriteFile(b.markerPath(), nil, 0o644); err != nil {
		return nil, fmt.Errorf("write adoption marker: %w", err)
	}
	if _, err := repo.CreateRemote(&gitconfig.RemoteConfig{
		Name: defaultRemote,
		URLs: []string{b.cfg.GitRemoteURL},
	}); err != nil {
		return nil, fmt.Errorf("create remote: %w", err)
	}
	if err := b.finishAdoption(ctx, repo, adoptNew); err != nil {
		return nil, err
	}
	return repo, nil
}

func (b *gitBackend) markerPath() string {
	return filepath.Join(b.cfg.ProjectDir, git.GitDirName, adoptingMarker)
}

// Why finishAdoption runs. Only adoptNew and adoptInterrupted are proof that
// the app never ran on the incomplete project: the marker exists from right
// after `git init` until the last step, and restore never exits 0 while it
// does. adoptUnborn and adoptNoIndex without the marker are volumes left by
// a version that had no marker — the app may have started on the partial
// tree and written its own scaffold, which resuming would keep as a local
// modification and the next save would push over the customer's project.
const (
	adoptNew         = "new"
	adoptInterrupted = "interrupted"
	adoptUnborn      = "unborn"
	adoptNoIndex     = "no-index"
)

// adoptionPending says why an existing repository still needs adoption
// finished, or "" when it does not:
//
//   - adoptInterrupted: the adoption marker is still there.
//   - adoptUnborn: no marker, and the branch has no commit (a .git left by a
//     version without the marker, or a crash between `git init` and writing
//     the marker).
//   - adoptNoIndex: no marker, and the branch has a commit but there is no
//     index — a version without the marker died between pointing the branch
//     and loading the index. Every completed adoption and every save writes
//     an index.
func (b *gitBackend) adoptionPending(repo *git.Repository) string {
	if _, err := os.Lstat(b.markerPath()); err == nil {
		return adoptInterrupted
	}
	if _, err := repo.Head(); errors.Is(err, plumbing.ErrReferenceNotFound) {
		return adoptUnborn
	}
	if _, err := os.Lstat(filepath.Join(b.cfg.ProjectDir, git.GitDirName, "index")); errors.Is(err, os.ErrNotExist) {
		return adoptNoIndex
	}
	return ""
}

// errLegacyAdoption is the loud failure for an incomplete adoption without
// the marker next to a remote branch: finishing it could publish whatever
// the app wrote, so a human follows the README's manual recovery.
func (b *gitBackend) errLegacyAdoption(reason, remoteHash string) error {
	what := "has no commits"
	if reason == adoptNoIndex {
		what = "has a commit but no index"
	}
	return fmt.Errorf(
		"local branch %q %s and %s/%s is at %s, with no adoption marker: an earlier version "+
			"left this adoption incomplete and the app may have run on the partial project; "+
			"not resuming automatically — follow \"Manual recovery\" in the snapshot-sidecar "+
			"README (delete the whole volume, or move app-created files aside, then delete %s)",
		b.cfg.GitBranch, what, defaultRemote, b.cfg.GitBranch, remoteHash,
		filepath.Join(b.cfg.ProjectDir, git.GitDirName))
}

// finishAdoption runs (or re-runs) every adoption step after `git init` and
// removes the marker last. Each step is idempotent and none overwrites a
// local file, so it is safe to repeat after a crash at any point:
//
//   - unborn branch, remote branch exists: point the branch at it.
//   - unborn branch, no remote branch (empty remote): initial import. Also
//     done without the marker — there is no remote project to overwrite.
//   - branch already has a commit: keep it — never move a born branch —
//     and only reload the index and materialize what is missing.
//
// Without the marker (adoptUnborn next to a remote branch, adoptNoIndex) it
// refuses with errLegacyAdoption instead.
func (b *gitBackend) finishAdoption(ctx context.Context, repo *git.Repository, reason string) (err error) {
	ctx, span := tel.tracer.Start(ctx, "git.adopt", trace.WithAttributes(
		attribute.String("git.branch", b.cfg.GitBranch),
		attribute.String("git.adopt.reason", reason),
	))
	defer func() {
		recordErr(span, err)
		span.End()
	}()

	branchRef := plumbing.NewBranchReferenceName(b.cfg.GitBranch)
	// Branch tracking config so plain pulls/pushes resolve.
	if err := repo.CreateBranch(&gitconfig.Branch{
		Name:   b.cfg.GitBranch,
		Remote: defaultRemote,
		Merge:  branchRef,
	}); err != nil && !errors.Is(err, git.ErrBranchExists) {
		return fmt.Errorf("create branch config: %w", err)
	}

	if err := b.fetch(ctx, repo); err != nil {
		return err
	}

	var target plumbing.Hash
	headRef, err := repo.Head()
	switch {
	case err == nil:
		if reason == adoptNoIndex {
			remote := "(no remote branch)"
			if ref, rerr := repo.Reference(plumbing.NewRemoteReferenceName(defaultRemote, b.cfg.GitBranch), true); rerr == nil {
				remote = ref.Hash().String()
			}
			return b.errLegacyAdoption(reason, remote)
		}
		target = headRef.Hash()
		span.SetAttributes(attribute.String("git.adopt.mode", "resume"))
	case errors.Is(err, plumbing.ErrReferenceNotFound):
		remoteRef, err := repo.Reference(plumbing.NewRemoteReferenceName(defaultRemote, b.cfg.GitBranch), true)
		if errors.Is(err, plumbing.ErrReferenceNotFound) {
			// Empty remote, or remote has refs but not our branch — the same
			// thing from this branch's point of view.
			span.SetAttributes(attribute.String("git.adopt.mode", "empty-remote"))
			if err := b.adoptEmptyRemote(ctx, repo); err != nil {
				return err
			}
			return b.clearMarker()
		}
		if err != nil {
			return fmt.Errorf("resolve remote branch: %w", err)
		}
		if reason != adoptNew && reason != adoptInterrupted {
			return b.errLegacyAdoption(reason, remoteRef.Hash().String())
		}
		target = remoteRef.Hash()
		span.SetAttributes(attribute.String("git.adopt.mode", "existing-remote"))
		// Point the local branch (and thereby HEAD, set at init) at the
		// remote commit.
		if err := repo.Storer.SetReference(plumbing.NewHashReference(branchRef, target)); err != nil {
			return fmt.Errorf("set branch ref: %w", err)
		}
	default:
		return fmt.Errorf("head: %w", err)
	}

	commit, err := repo.CommitObject(target)
	if err != nil {
		return fmt.Errorf("read commit %s: %w", target, err)
	}
	// Load the commit's tree into the index. MixedReset leaves the working
	// tree alone — local files are never overwritten.
	wt, err := repo.Worktree()
	if err != nil {
		return fmt.Errorf("worktree: %w", err)
	}
	if err := wt.Reset(&git.ResetOptions{Mode: git.MixedReset, Commit: target}); err != nil {
		return fmt.Errorf("reset index: %w", err)
	}
	written, err := b.materializeMissing(commit)
	if err != nil {
		return err
	}
	if err := b.clearMarker(); err != nil {
		return err
	}

	span.SetAttributes(
		attribute.Int("git.adopt.files_written", written),
		attrHash.String(target.String()),
	)
	b.logger.Info("adopted existing directory",
		"commit", target.String(),
		"filesWritten", written,
		"reason", reason,
	)
	return nil
}

func (b *gitBackend) clearMarker() error {
	if err := os.Remove(b.markerPath()); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove adoption marker: %w", err)
	}
	return nil
}

// fetch fetches origin with prune. Already-up-to-date and an empty remote are
// not errors: an empty remote (first boot, or a git server recreated without
// its data) is "nothing to fetch". A remote-tracking branch whose branch is
// gone from the remote is removed — by Prune on a remote with other refs, by
// hand on an empty one (go-git returns before pruning there) — otherwise save
// would compare against it, report "unchanged" and never push the project
// back.
func (b *gitBackend) fetch(ctx context.Context, repo *git.Repository) error {
	err := b.remoteOp(ctx, "git.fetch", func(ctx context.Context) error {
		return repo.FetchContext(ctx, &git.FetchOptions{
			RemoteName:    defaultRemote,
			ClientOptions: b.clientOpts,
			Prune:         true,
		})
	})
	switch {
	case err == nil, errors.Is(err, git.NoErrAlreadyUpToDate):
		return nil
	case errors.Is(err, transport.ErrEmptyRemoteRepository):
		trackRef := plumbing.NewRemoteReferenceName(defaultRemote, b.cfg.GitBranch)
		if _, rerr := repo.Reference(trackRef, false); rerr == nil {
			b.logger.Warn("remote is empty: dropping the stale remote-tracking branch, the next save pushes again",
				"ref", trackRef.String())
			if rerr := repo.Storer.RemoveReference(trackRef); rerr != nil {
				return fmt.Errorf("remove stale %s: %w", trackRef, rerr)
			}
		}
		return nil
	default:
		return fmt.Errorf("fetch: %w", err)
	}
}

// materializeMissing writes tree files that do not exist on disk yet.
// Existing files are left untouched (they show up as uncommitted
// modifications instead — see adopt).
func (b *gitBackend) materializeMissing(commit *object.Commit) (int, error) {
	tree, err := commit.Tree()
	if err != nil {
		return 0, fmt.Errorf("read tree: %w", err)
	}

	written := 0
	err = tree.Files().ForEach(func(f *object.File) error {
		target := filepath.Join(b.cfg.ProjectDir, filepath.FromSlash(f.Name))
		if _, err := os.Lstat(target); err == nil {
			return nil
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}

		mode, err := f.Mode.ToOSFileMode()
		if err != nil {
			mode = 0o644
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return err
		}
		r, err := f.Reader()
		if err != nil {
			return err
		}
		defer func() { _ = r.Close() }()

		out, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, mode.Perm())
		if err != nil {
			return err
		}
		if _, err := out.ReadFrom(r); err != nil {
			_ = out.Close()
			return err
		}
		if err := out.Close(); err != nil {
			return err
		}
		written++
		return nil
	})
	if err != nil {
		return written, fmt.Errorf("materialize tree files: %w", err)
	}
	return written, nil
}

// adoptEmptyRemote creates the initial import commit from whatever is in the
// project directory and pushes it. Defensive path — the repo seeder normally
// pushes README/.gitignore before the sidecar ever runs.
func (b *gitBackend) adoptEmptyRemote(ctx context.Context, repo *git.Repository) error {
	wt, err := repo.Worktree()
	if err != nil {
		return fmt.Errorf("worktree: %w", err)
	}

	ignorePath := filepath.Join(b.cfg.ProjectDir, ".gitignore")
	if _, err := os.Lstat(ignorePath); errors.Is(err, os.ErrNotExist) {
		if err := os.WriteFile(ignorePath, []byte(defaultGitignore), 0o644); err != nil {
			return fmt.Errorf("write default .gitignore: %w", err)
		}
	}

	if err := wt.AddWithOptions(&git.AddOptions{All: true}); err != nil {
		return fmt.Errorf("add: %w", err)
	}
	_, err = wt.Commit("snapshot-sidecar: initial import", &git.CommitOptions{
		Author:            b.signature(),
		AllowEmptyCommits: true, // a bare .gitignore-only dir is a valid import
	})
	if err != nil {
		return fmt.Errorf("commit initial import: %w", err)
	}

	err = b.remoteOp(ctx, "git.push", func(ctx context.Context) error {
		return repo.PushContext(ctx, &git.PushOptions{RemoteName: defaultRemote, ClientOptions: b.clientOpts})
	})
	if err != nil && !errors.Is(err, git.NoErrAlreadyUpToDate) {
		// Lost a race against another writer — serve's save loop retries.
		trace.SpanFromContext(ctx).AddEvent("initial import push failed, save loop will retry")
		b.logger.Warn("initial import push failed", "err", err)
		return nil
	}
	b.logger.Info("initial import pushed")
	return nil
}

func (b *gitBackend) signature() *object.Signature {
	return &object.Signature{
		Name:  b.cfg.GitAuthorName,
		Email: b.cfg.GitAuthorEmail,
		When:  time.Now(),
	}
}

// ── serve: RPCs ──────────────────────────────────────────────────────────────

// TriggerSnapshot implements snapshotv1connect.SnapshotServiceHandler.
func (b *gitBackend) TriggerSnapshot(
	ctx context.Context,
	_ *connect.Request[snapshotv1.TriggerSnapshotRequest],
) (*connect.Response[snapshotv1.TriggerSnapshotResponse], error) {
	result, err := b.save(ctx)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	return connect.NewResponse(result), nil
}

// ListSnapshots implements snapshotv1connect.SnapshotServiceHandler. Commits
// map into the snapshot shape: key = "<branch>@<short sha>", hash = full
// sha, timestamp = committer time. Commits not on the remote yet are marked
// "(unpushed)".
func (b *gitBackend) ListSnapshots(
	_ context.Context,
	_ *connect.Request[snapshotv1.ListSnapshotsRequest],
) (*connect.Response[snapshotv1.ListSnapshotsResponse], error) {
	head, err := b.repo.Head()
	if errors.Is(err, plumbing.ErrReferenceNotFound) {
		return connect.NewResponse(&snapshotv1.ListSnapshotsResponse{}), nil
	}
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}

	var remoteHash plumbing.Hash
	if remoteRef, err := b.repo.Reference(
		plumbing.NewRemoteReferenceName(defaultRemote, b.cfg.GitBranch), true,
	); err == nil {
		remoteHash = remoteRef.Hash()
	}

	iter, err := b.repo.Log(&git.LogOptions{From: head.Hash()})
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	defer iter.Close()

	var snapshots []*snapshotv1.Snapshot
	pushed := false
	err = iter.ForEach(func(c *object.Commit) error {
		if len(snapshots) >= listSnapshotsLimit {
			return errIterDone
		}
		if c.Hash == remoteHash {
			pushed = true
		}
		key := fmt.Sprintf("%s@%s", b.cfg.GitBranch, shortHash(c.Hash.String()))
		if !pushed {
			key += " (unpushed)"
		}
		snapshots = append(snapshots, &snapshotv1.Snapshot{
			Key:       key,
			Hash:      c.Hash.String(),
			Timestamp: c.Committer.When.UTC().Format(time.RFC3339),
		})
		return nil
	})
	if err != nil && !errors.Is(err, errIterDone) {
		return nil, connect.NewError(connect.CodeInternal, err)
	}

	return connect.NewResponse(&snapshotv1.ListSnapshotsResponse{
		Snapshots: snapshots,
	}), nil
}

var errIterDone = errors.New("iteration done")

// ── serve: save / sync ───────────────────────────────────────────────────────

// save commits the dirty working tree and plain-pushes. When the push is
// rejected because the remote moved, it fetches and reconciles (gitmerge.go)
// and pushes the replayed head: status "created", or "conflict" when a path
// changed on both sides (the local side is on the branch named in
// /debug/sync-status). "remote_changed" is left for a reconcile that could
// not finish now — the working tree changed under it, or the remote moved
// again — and the next sync finishes it; the commit stays local meanwhile.
func (b *gitBackend) save(ctx context.Context) (resp *snapshotv1.TriggerSnapshotResponse, err error) {
	ctx, span := tel.tracer.Start(ctx, "snapshot.save", trace.WithAttributes(
		attrBackend.String(backendGit),
		attrTrigger.String(triggerFrom(ctx)),
		attribute.String("git.branch", b.cfg.GitBranch),
	))
	defer span.End()

	start := time.Now()
	defer func() {
		status := "error"
		if resp != nil {
			status = resp.GetStatus()
		}
		span.SetAttributes(attrStatus.String(status))
		recordErr(span, err)
		tel.saveDuration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(
			withErrType([]attribute.KeyValue{
				attrBackend.String(backendGit),
				attrStatus.String(status),
			}, err)...,
		))
	}()

	if !b.busyMu.TryLock() {
		span.AddEvent("save skipped: a save or sync is already running")
		return &snapshotv1.TriggerSnapshotResponse{Status: "busy"}, nil
	}
	defer b.busyMu.Unlock()
	defer b.refreshState()

	if err := b.finishPendingCheckout(); err != nil {
		// Nothing may be committed over a half-done checkout.
		if isBlocked(err) {
			b.setLastError(err)
			return &snapshotv1.TriggerSnapshotResponse{Status: "remote_changed"}, nil
		}
		return nil, err
	}
	if _, err := b.commitDirty(ctx, "save"); err != nil {
		if errors.Is(err, errIndexLocked) {
			span.AddEvent("save skipped: " + err.Error())
			return &snapshotv1.TriggerSnapshotResponse{Status: "busy"}, nil
		}
		return nil, err
	}

	head, err := b.repo.Head()
	if err != nil {
		return nil, fmt.Errorf("head: %w", err)
	}
	if remoteRef, err := b.repo.Reference(
		plumbing.NewRemoteReferenceName(defaultRemote, b.cfg.GitBranch), true,
	); err == nil && remoteRef.Hash() == head.Hash() {
		hash := head.Hash().String()
		span.SetAttributes(attrHash.String(hash))
		return &snapshotv1.TriggerSnapshotResponse{Status: "unchanged", Hash: hash}, nil
	}

	status, conflictBranch := "created", ""
	err = b.pushBranch(ctx)
	if err != nil && isNonFastForward(err) {
		span.AddEvent("push rejected: non-fast-forward, reconciling with the remote")
		b.logger.Info("push rejected: remote changed, reconciling")
		status, conflictBranch, err = b.saveReconcile(ctx)
	}
	if err != nil && !errors.Is(err, git.NoErrAlreadyUpToDate) {
		return nil, fmt.Errorf("push: %w", err)
	}

	head, err = b.repo.Head()
	if err != nil {
		return nil, fmt.Errorf("head: %w", err)
	}
	hash := head.Hash().String()
	key := fmt.Sprintf("%s@%s", b.cfg.GitBranch, shortHash(hash))
	span.SetAttributes(attrKey.String(key), attrHash.String(hash))
	if status != "remote_changed" {
		b.stateMu.Lock()
		b.state.LastSave = time.Now().UTC().Format(time.RFC3339)
		b.stateMu.Unlock()
		b.logger.Info("saved", "key", key, "status", status)
	}
	return &snapshotv1.TriggerSnapshotResponse{Status: status, Key: key, Hash: hash, ConflictBranch: conflictBranch}, nil
}

// saveReconcile is save's answer to a rejected push: fetch, reconcile, and
// map the outcome onto a save status, plus the conflict branch for
// "conflict".
func (b *gitBackend) saveReconcile(ctx context.Context) (string, string, error) {
	if err := b.fetch(ctx, b.repo); err != nil {
		return "", "", err
	}
	res, err := b.reconcile(ctx)
	if isBlocked(err) {
		b.setLastError(err)
	}
	return saveStatus(res, err)
}

// saveStatus maps a reconcile outcome onto a save status. The conflict
// branch goes with every outcome whose checkout already put the remote
// version in place, including one whose final push failed
// (remote_changed): the next save may then push cleanly, and this is the
// only answer that tells the user where their version went.
func saveStatus(res reconcileResult, err error) (status, conflictBranch string, _ error) {
	switch {
	case errors.Is(err, errIndexLocked):
		return "busy", "", nil
	case isBlocked(err):
		return "remote_changed", "", nil
	case err != nil:
		return "", "", err
	}
	if res.Conflict != nil {
		conflictBranch = res.Conflict.Branch
	}
	if !res.Pushed {
		return "remote_changed", conflictBranch, nil
	}
	if res.Conflict != nil {
		return "conflict", conflictBranch, nil
	}
	return "created", "", nil
}

// commitDirty commits the whole working tree (.gitignore-aware) if it has
// changes, holding .git/index.lock. Returns whether a commit was made.
func (b *gitBackend) commitDirty(ctx context.Context, what string) (bool, error) {
	span := trace.SpanFromContext(ctx)
	status, err := b.wt.Status()
	if err != nil {
		return false, fmt.Errorf("status: %w", err)
	}
	span.SetAttributes(attribute.Bool("git.worktree.dirty", !status.IsClean()))
	if status.IsClean() {
		return false, nil
	}
	span.SetAttributes(attribute.Int("git.worktree.changed_files", len(status)))

	release, err := b.lockIndex()
	if err != nil {
		return false, err
	}
	defer release()
	if err := b.wt.AddWithOptions(&git.AddOptions{All: true}); err != nil {
		return false, fmt.Errorf("add: %w", err)
	}
	msg := "snapshot-sidecar: " + what + " " + time.Now().UTC().Format(time.RFC3339)
	h, err := b.wt.Commit(msg, &git.CommitOptions{Author: b.signature()})
	if err != nil {
		if errors.Is(err, git.ErrEmptyCommit) {
			return false, nil
		}
		return false, fmt.Errorf("commit: %w", err)
	}
	if err := b.expectRef(plumbing.HEAD, h); err != nil {
		return false, fmt.Errorf("commit: %w", err)
	}
	span.AddEvent("commit created")
	return true, nil
}

// pushBranch plain-pushes the tracked branch, and only it: conflict branches
// are pushed once by preserveLocal and never again (a human may delete them).
func (b *gitBackend) pushBranch(ctx context.Context) error {
	ref := plumbing.NewBranchReferenceName(b.cfg.GitBranch).String()
	return b.remoteOp(ctx, "git.push", func(ctx context.Context) error {
		return b.repo.PushContext(ctx, &git.PushOptions{
			RemoteName:    defaultRemote,
			RefSpecs:      []gitconfig.RefSpec{gitconfig.RefSpec(ref + ":" + ref)},
			ClientOptions: b.clientOpts,
		})
	})
}

// remoteOp wraps a fetch/push/pull in a span. Up-to-date, empty-remote and
// non-fast-forward outcomes are routine here (first boot, idle box, human
// pushed to the remote), so they land as attributes rather than span errors;
// the caller decides what is actually fatal.
func (b *gitBackend) remoteOp(ctx context.Context, name string, fn func(context.Context) error) error {
	ctx, span := tel.tracer.Start(ctx, name, trace.WithAttributes(
		attribute.String("git.branch", b.cfg.GitBranch),
		attribute.String("git.remote", defaultRemote),
	))
	defer span.End()

	err := fn(ctx)
	switch {
	case err == nil:
	case errors.Is(err, git.NoErrAlreadyUpToDate):
		span.SetAttributes(attribute.Bool("git.up_to_date", true))
	case errors.Is(err, transport.ErrEmptyRemoteRepository):
		span.SetAttributes(attribute.Bool("git.remote_empty", true))
	case isNonFastForward(err):
		span.SetAttributes(attribute.Bool("git.non_fast_forward", true))
	default:
		recordErr(span, err)
	}
	return err
}

func isNonFastForward(err error) bool {
	// Pull surfaces the sentinel; push rejections are wrapped strings
	// (remote.go: "non-fast-forward update: <ref>").
	return errors.Is(err, git.ErrNonFastForwardUpdate) ||
		strings.Contains(err.Error(), "non-fast-forward")
}

// syncLoop periodically reconciles the working tree with the remote. It
// commits and pushes only to join a remote that moved (see syncOnce);
// publishing local edits on their own is save's job.
func (b *gitBackend) syncLoop(ctx context.Context, interval time.Duration) {
	// One immediate iteration so a fresh pod converges without waiting.
	if err := b.syncOnce(ctx); err != nil {
		b.logger.Error("sync failed", "err", err)
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := b.syncOnce(ctx); err != nil {
				b.logger.Error("sync failed", "err", err)
			}
		}
	}
}

// syncOnce fetches and, when the remote moved, reconciles:
//
//   - remote unchanged (in-sync, or only local commits/edits): nothing — the
//     tick costs one ref advertisement and no worktree scan.
//   - remote moved: a writer commits its dirty tree, then reconcile replays
//     local commits onto the remote, moves the working tree and pushes. A
//     reader reconciles without committing; its uncommitted edits stay as
//     they are unless an incoming change touches the same path, which
//     blocks the sync until they are gone.
//
// Content outcomes (blocked, conflict) are reported, not returned: only a
// failure to talk to the remote or to write the repository is an error.
func (b *gitBackend) syncOnce(ctx context.Context) (err error) {
	ctx, span := tel.tracer.Start(ctx, "snapshot.sync", trace.WithAttributes(
		attribute.String("git.branch", b.cfg.GitBranch),
	))
	defer span.End()

	start := time.Now()
	result := "skipped"
	defer func() {
		span.SetAttributes(attrSyncResult.String(result))
		recordErr(span, err)
		tel.syncDuration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(
			withErrType([]attribute.KeyValue{attrSyncResult.String(result)}, err)...,
		))
		b.stateMu.Lock()
		b.state.LastSyncResult = result
		b.stateMu.Unlock()
	}()

	if !b.busyMu.TryLock() {
		span.AddEvent("sync skipped: a save is running, next tick catches up")
		return nil
	}
	defer b.busyMu.Unlock()

	if perr := b.finishPendingCheckout(); perr != nil {
		// Nothing may be committed or checked out over a half-done
		// checkout; the next tick retries.
		b.setLastError(perr)
		if isBlocked(perr) {
			result = "blocked"
			return nil
		}
		return perr
	}

	// Local err vars: the deferred recorder reads the *returned* error, so an
	// up-to-date pull must not leak into it. fetch already treats up-to-date
	// and an empty remote as success.
	if ferr := b.fetch(ctx, b.repo); ferr != nil {
		b.setLastError(ferr)
		return ferr
	}
	b.stateMu.Lock()
	b.state.LastFetch = time.Now().UTC().Format(time.RFC3339)
	b.stateMu.Unlock()

	rel := b.relation()
	span.SetAttributes(attrGitState.String(rel))
	switch rel {
	case "unborn":
		// Opening the repository finishes an incomplete adoption, so this
		// should not happen; if it does, fail loudly so the init container
		// does not start the app on an empty project. A restart resumes the
		// adoption.
		state := b.refreshState()
		b.stateMu.Lock()
		remoteHead := b.state.RemoteHead
		b.stateMu.Unlock()
		span.SetAttributes(attrGitState.String(state))
		uerr := fmt.Errorf(
			"local branch %q has no commits but %s/%s is at %s: adoption did not complete; "+
				"restart to resume it, or see \"Manual recovery\" in the snapshot-sidecar README",
			b.cfg.GitBranch, defaultRemote, b.cfg.GitBranch, remoteHead)
		b.setLastError(uerr)
		return uerr
	case "in-sync", "ahead":
		// The remote did not move: nothing to take in. Uncommitted edits and
		// unpushed commits are save's to publish.
		if rel == "in-sync" {
			result = "up-to-date"
		}
		return nil
	}

	// behind or diverged: the remote moved.
	if b.writer {
		if _, cerr := b.commitDirty(ctx, "sync"); cerr != nil {
			if errors.Is(cerr, errIndexLocked) {
				span.AddEvent("sync skipped: " + cerr.Error())
				return nil
			}
			b.setLastError(cerr)
			return cerr
		}
	}

	res, rerr := b.reconcile(ctx)
	defer b.refreshState()
	switch {
	case errors.Is(rerr, errIndexLocked):
		span.AddEvent("sync skipped: " + rerr.Error())
		return nil
	case isBlocked(rerr):
		result = "blocked"
		span.AddEvent("sync blocked: " + rerr.Error())
		b.logger.Info("sync blocked", "reason", rerr.Error())
		b.setLastError(rerr)
		return nil
	case rerr != nil:
		b.setLastError(rerr)
		return rerr
	}

	result = res.Result
	now := time.Now().UTC().Format(time.RFC3339)
	b.stateMu.Lock()
	b.state.LastPull = now
	if res.Pushed && res.Result != "pulled" {
		b.state.LastSave = now
	}
	if res.Pushed {
		b.state.LastError = ""
	}
	b.stateMu.Unlock()
	b.logger.Info("synced with remote", "result", res.Result, "head", res.Head.String(), "pushed", res.Pushed)
	return nil
}

// relation compares the local branch with the remote-tracking branch from
// refs alone — no working-tree scan, so a tick where nothing moved is cheap:
// unborn | in-sync | ahead | behind | diverged. "in-sync" also covers "no
// remote branch" (nothing to take in).
func (b *gitBackend) relation() string {
	remoteRef, remoteErr := b.repo.Reference(
		plumbing.NewRemoteReferenceName(defaultRemote, b.cfg.GitBranch), true,
	)
	headRef, err := b.repo.Head()
	if err != nil {
		if remoteErr == nil {
			return "unborn"
		}
		return "in-sync"
	}
	if remoteErr != nil {
		return "ahead"
	}
	return b.ancestry(headRef.Hash(), remoteRef.Hash())
}

// ancestry classifies head against remote: in-sync | ahead | behind | diverged.
func (b *gitBackend) ancestry(head, remote plumbing.Hash) string {
	if head == remote {
		return "in-sync"
	}
	headC, errH := b.repo.CommitObject(head)
	remoteC, errR := b.repo.CommitObject(remote)
	if errH != nil || errR != nil {
		return "diverged" // can't prove ancestry: be conservative
	}
	if ok, err := remoteC.IsAncestor(headC); err == nil && ok {
		return "ahead"
	}
	if ok, err := headC.IsAncestor(remoteC); err == nil && ok {
		return "behind"
	}
	return "diverged"
}

// refreshState reclassifies local vs remote and records it for
// /debug/sync-status. Returns the new state.
func (b *gitBackend) refreshState() string {
	state, head, remote := b.classify()
	b.stateMu.Lock()
	b.state.State = state
	b.state.Head = head
	b.state.RemoteHead = remote
	b.stateMu.Unlock()
	return state
}

func (b *gitBackend) classify() (state, head, remote string) {
	remoteRef, remoteErr := b.repo.Reference(
		plumbing.NewRemoteReferenceName(defaultRemote, b.cfg.GitBranch), true,
	)
	if remoteErr == nil {
		remote = remoteRef.Hash().String()
	}

	headRef, err := b.repo.Head()
	if err != nil {
		// Unborn local branch. Next to an empty remote there is nothing to
		// compare yet; next to a remote with commits, adoption never finished
		// and the working tree is missing the project (opening the repository
		// normally resumes it — see adoptionPending).
		if remoteErr == nil {
			return "unborn", "", remote
		}
		return "in-sync", "", ""
	}
	head = headRef.Hash().String()

	status, err := b.wt.Status()
	if err == nil && !status.IsClean() {
		state = "dirty"
	}

	if remoteErr != nil {
		if state == "" {
			state = "ahead" // no remote branch: everything local is unpushed
		}
		return state, head, ""
	}

	if state != "" { // dirty trumps ahead/behind in the reported state
		return state, head, remote
	}
	return b.ancestry(headRef.Hash(), remoteRef.Hash()), head, remote
}

// keepsLocal says whether a checkout must stop rather than move local work
// (an uncommitted edit of a tracked file, a new non-ignored file) aside: on a
// writer, and in restore, which cannot tell a writer's volume from a
// reader's. Only a serving reader moves its own edits aside.
func (b *gitBackend) keepsLocal() bool {
	return b.writer || b.restoring
}

func (b *gitBackend) setLastError(err error) {
	b.stateMu.Lock()
	b.state.LastError = err.Error()
	b.stateMu.Unlock()
}

// registerDebug exposes GET /debug/sync-status on the sidecar mux.
func (b *gitBackend) registerDebug(mux *http.ServeMux) {
	mux.HandleFunc("GET /debug/sync-status", func(w http.ResponseWriter, _ *http.Request) {
		// Reclassify on demand (cheap, local-only) unless a save/sync holds
		// the lock — then report the last recorded state.
		if b.busyMu.TryLock() {
			b.refreshState()
			b.busyMu.Unlock()
		}
		b.stateMu.Lock()
		state := b.state
		b.stateMu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(state)
	})
}

// ── restore ──────────────────────────────────────────────────────────────────

// restoreGit is the init-container entrypoint: open-or-adopt the project
// directory, then one sync as a reader (the init container sets no
// AUTOSAVE_INTERVAL): a clone left diverged by an earlier version is
// reconciled here, before the app starts. Content-level outcomes (dirty,
// blocked) exit 0 — serve owns them; only config/transport errors fail the
// init container.
func restoreGit(ctx context.Context, logger *slog.Logger, cfg envConfig) error {
	b, err := newGitBackend(ctx, logger, cfg)
	if err != nil {
		return err
	}
	b.restoring = true
	if err := b.syncOnce(ctx); err != nil {
		return err
	}
	state := b.refreshState()
	trace.SpanFromContext(ctx).SetAttributes(attrGitState.String(state))
	logger.Info("restore complete", "state", state)
	return nil
}
