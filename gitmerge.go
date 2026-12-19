package main

// Reconciling a working clone with a remote that moved.
//
// The project directory has more than one writer: the app on the volume (Rill
// Developer saves to disk as soon as someone edits) and whoever commits to the
// remote directly (a console, an API, a human in the git server's UI). Both
// sides only ever add commits; neither forces. So when the remote moves while
// the clone has its own commits, the two histories fork and a plain push or a
// fast-forward pull can no longer join them.
//
// reconcile joins them without a merge commit and without force:
//
//  1. Find the merge base B of the local head L and the remote head R, and the
//     net change on each side (B→L, B→R) per path.
//  2. A path changed on both sides to different content is a conflict. So is a
//     local path that can no longer exist next to the remote tree (a file
//     where the remote now has a directory, or the other way round).
//  3. If there is a conflict, L is pushed to conflict/<branch>/<short L> first,
//     so the local side of every conflicting path stays recoverable. Nothing
//     below runs unless that push succeeded.
//  4. The local commits are replayed onto R, one new commit per local commit,
//     carrying only the paths the remote did not change: the remote side wins
//     every conflicting path (see "Conflict rule" in the README for why).
//  5. The working tree moves from L to the new head N, touching only the paths
//     that differ between them (checkout). On a writer, a tracked path that
//     holds neither L's nor N's version is an edit in progress: the reconcile
//     stops, and the edit is committed and replayed on the next tick. What is
//     in the way but untracked (or a reader's own edit) is moved aside into
//     .git/snapshot-sidecar-preserved instead of blocking forever.
//  6. The branch and the index move to N, and N is plain-pushed. It descends
//     from R, so the push is a fast-forward unless the remote moved again, in
//     which case the next tick repeats this.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"syscall"
	"time"

	git "github.com/go-git/go-git/v6"
	gitconfig "github.com/go-git/go-git/v6/config"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/filemode"
	"github.com/go-git/go-git/v6/plumbing/format/gitignore"
	"github.com/go-git/go-git/v6/plumbing/object"
)

// treeEntry is a non-directory entry of a flattened tree: a file, an
// executable, a symlink or a gitlink.
type treeEntry struct {
	Mode filemode.FileMode
	Hash plumbing.Hash
}

// flatTree maps a slash-separated path to its entry. Directories are implied.
type flatTree map[string]treeEntry

// treeChanges maps a path to its new entry; nil means deleted.
type treeChanges map[string]*treeEntry

// maxReplayCommits bounds per-commit replay; a longer local history is
// replayed as one commit with the same net content.
const maxReplayCommits = 200

// conflictFile, inside .git, keeps the last conflict across restarts so
// /debug/sync-status still shows it after the pod is replaced.
const conflictFile = "snapshot-sidecar-conflict.json"

// checkoutTmpDir, inside .git, holds files being written by a checkout. They
// are renamed into place, so the app's file watcher only ever sees whole
// files, and a crash never leaves a stray file in the project directory for
// the next save to commit.
const checkoutTmpDir = "snapshot-sidecar-tmp"

// gitConflict describes the last time both sides changed the same path.
type gitConflict struct {
	At string `json:"at"`
	// Branch on the remote holding the local side as it was (every
	// conflicting path in its local version).
	Branch     string   `json:"branch"`
	LocalHead  string   `json:"localHead"`
	RemoteHead string   `json:"remoteHead"`
	Paths      []string `json:"paths"`
	// Resolution is what the branch now holds for Paths: always
	// "remote" — see "Conflict rule" in the README.
	Resolution string `json:"resolution"`
}

// errWorktreeChanged stops a reconcile: a tracked path it has to replace
// holds content that is neither the old nor the new version — the app is
// editing it right now. The next tick commits the edit (writer) and retries.
type errWorktreeChanged struct{ path string }

func (e errWorktreeChanged) Error() string {
	return fmt.Sprintf("%s changed on disk during the sync; it is picked up on the next one", e.path)
}

// errBlocked wraps any other reason a reconcile stopped that a later attempt
// can clear (a failed write in the working tree, the conflict branch not
// reaching the remote). Like errWorktreeChanged it is a reported outcome,
// not a failure of the sidecar: restore still exits 0, serve retries.
type errBlocked struct{ err error }

func (e errBlocked) Error() string { return e.err.Error() }
func (e errBlocked) Unwrap() error { return e.err }

// isBlocked says whether err is a content-level stop (see errBlocked).
func isBlocked(err error) bool {
	var changed errWorktreeChanged
	var blocked errBlocked
	return errors.As(err, &changed) || errors.As(err, &blocked) || errors.Is(err, errIndexLocked)
}

// reconcileResult is what one reconcile did.
type reconcileResult struct {
	// Result: up-to-date | pulled (fast-forward) | rebased (local commits
	// replayed) | conflict (replayed, remote side kept for Conflict.Paths) |
	// blocked (the working tree changed under the sync; nothing written).
	Result   string
	Head     plumbing.Hash
	Pushed   bool // Head reached the remote (or nothing needed pushing)
	Conflict *gitConflict
}

// reconcile joins the local branch with the fetched remote-tracking branch.
// The caller holds busyMu, has fetched, and — on a writer — has committed the
// working tree. See the file comment for the steps.
func (b *gitBackend) reconcile(ctx context.Context) (res reconcileResult, err error) {
	headRef, err := b.repo.Head()
	if err != nil {
		return res, fmt.Errorf("head: %w", err)
	}
	remoteRef, err := b.repo.Reference(plumbing.NewRemoteReferenceName(defaultRemote, b.cfg.GitBranch), true)
	if err != nil {
		return res, fmt.Errorf("resolve remote branch: %w", err)
	}
	if headRef.Hash() == remoteRef.Hash() {
		return reconcileResult{Result: "up-to-date", Head: headRef.Hash(), Pushed: true}, nil
	}

	local, err := b.repo.CommitObject(headRef.Hash())
	if err != nil {
		return res, fmt.Errorf("read local head: %w", err)
	}
	remote, err := b.repo.CommitObject(remoteRef.Hash())
	if err != nil {
		return res, fmt.Errorf("read remote head: %w", err)
	}

	var base *object.Commit
	bases, err := local.MergeBase(remote)
	if err != nil {
		return res, fmt.Errorf("merge base: %w", err)
	}
	if len(bases) > 0 {
		base = bases[0]
	}

	baseTree, err := flattenCommit(base)
	if err != nil {
		return res, err
	}
	localTree, err := flattenCommit(local)
	if err != nil {
		return res, err
	}
	remoteTree, err := flattenCommit(remote)
	if err != nil {
		return res, err
	}
	localChanges := diffTrees(baseTree, localTree)
	remoteChanges := diffTrees(baseTree, remoteTree)

	target := remote.Hash
	res.Result = "pulled"
	var conflict *gitConflict
	if len(localChanges) > 0 {
		conflicts := conflictingPaths(remoteTree, localChanges, remoteChanges)
		if len(conflicts) > 0 {
			branch, err := b.preserveLocal(ctx, local.Hash)
			if err != nil {
				// Nothing changed yet; the next attempt pushes it again.
				return reconcileResult{Result: "blocked", Head: local.Hash}, errBlocked{err}
			}
			conflict = &gitConflict{
				At:         time.Now().UTC().Format(time.RFC3339),
				Branch:     branch,
				LocalHead:  local.Hash.String(),
				RemoteHead: remote.Hash.String(),
				Paths:      sortedKeys(conflicts),
				Resolution: "remote",
			}
			// Recorded now, not after the checkout: once the local side is on
			// the branch, a checkout that is interrupted and then finished by a
			// later tick no longer sees a conflict, and would never record it.
			b.recordConflict(conflict)
		}
		target, err = b.replay(local, base, remote, remoteTree, localChanges, remoteChanges, conflicts)
		if err != nil {
			return res, err
		}
		res.Result = "rebased"
		if conflict != nil {
			res.Result = "conflict"
		}
	}

	targetCommit, err := b.repo.CommitObject(target)
	if err != nil {
		return res, fmt.Errorf("read new head: %w", err)
	}
	targetTree, err := flattenCommit(targetCommit)
	if err != nil {
		return res, err
	}

	// The index lock is taken before the working tree is touched, so a lock
	// held elsewhere stops the reconcile while nothing has changed yet.
	release, err := b.lockIndex()
	if err != nil {
		return reconcileResult{Result: "blocked", Head: local.Hash}, err
	}
	a := b.newAside()
	// Recorded before the first write: if this checkout stops half-way, the
	// paths it wrote hold the remote's version while the branch is still at
	// the local head, and a writer's next commit would take them for its own
	// edits (undoing a later remote revert of them). finishPendingCheckout
	// rolls them back first.
	if err := b.writePendingCheckout(pendingCheckout{
		From: local.Hash.String(), To: target.String(), Preserved: filepath.ToSlash(a.dir()),
	}); err != nil {
		release()
		return reconcileResult{Result: "blocked", Head: local.Hash}, errBlocked{err}
	}
	err = b.checkout(localTree, targetTree, a)
	a.done()
	b.recordPreserved(a)
	if err != nil {
		release()
		var changed errWorktreeChanged
		if !errors.As(err, &changed) {
			err = errBlocked{err}
		}
		return reconcileResult{Result: "blocked", Head: local.Hash}, err
	}
	// MixedReset moves the branch and loads the index; the working tree
	// already matches.
	err = b.wt.Reset(&git.ResetOptions{Mode: git.MixedReset, Commit: target})
	if err == nil {
		err = b.expectRef(plumbing.HEAD, target)
	}
	if err == nil {
		b.clearPendingCheckout()
	}
	release()
	if err != nil {
		return res, fmt.Errorf("move branch to %s: %w", target, err)
	}
	res.Head = target
	res.Conflict = conflict

	if target == remote.Hash {
		res.Pushed = true
		return res, nil
	}
	perr := b.pushBranch(ctx)
	switch {
	case perr == nil, errors.Is(perr, git.NoErrAlreadyUpToDate):
		res.Pushed = true
	case isNonFastForward(perr):
		// The remote moved again between fetch and push. The replayed
		// commits stay local; the next sync replays them onto the new head.
		b.logger.Info("remote moved again during reconcile, next sync retries", "head", target.String())
	default:
		// The working tree and branch already moved; the commits stay local
		// and the next save or sync pushes them. Not fatal: restore must not
		// keep the pod from starting over a push it can retry.
		b.logger.Warn("push after reconcile failed, kept local", "head", target.String(), "err", perr)
		b.setLastError(fmt.Errorf("push after reconcile: %w", perr))
	}
	return res, nil
}

// preserveLocal points conflict/<branch>/<short> at the local head and pushes
// it. The name derives from the commit, so a retry pushes the same branch.
func (b *gitBackend) preserveLocal(ctx context.Context, local plumbing.Hash) (string, error) {
	name := fmt.Sprintf("conflict/%s/%s", b.cfg.GitBranch, shortHash(local.String()))
	ref := plumbing.NewBranchReferenceName(name)
	if err := b.repo.Storer.SetReference(plumbing.NewHashReference(ref, local)); err != nil {
		return "", fmt.Errorf("create %s: %w", name, err)
	}
	if err := b.expectRef(ref, local); err != nil {
		return "", fmt.Errorf("create %s: %w", name, err)
	}
	spec := gitconfig.RefSpec(ref.String() + ":" + ref.String())
	err := b.remoteOp(ctx, "git.push", func(ctx context.Context) error {
		return b.repo.PushContext(ctx, &git.PushOptions{
			RemoteName:    defaultRemote,
			RefSpecs:      []gitconfig.RefSpec{spec},
			ClientOptions: b.clientOpts,
		})
	})
	if err != nil && !errors.Is(err, git.NoErrAlreadyUpToDate) {
		return "", fmt.Errorf("push %s (local side of a conflict, nothing changed): %w", name, err)
	}
	b.logger.Warn("conflict: local side preserved", "branch", name, "commit", local.String())
	return name, nil
}

// replay builds the commits that carry the local changes onto remote, minus
// every path the remote changed (conflicting or identical) and minus the
// conflicts. One new commit per local commit when the local history is a
// first-parent chain back to the merge base; otherwise, or if a step would
// produce an invalid tree, one commit with the same net content.
func (b *gitBackend) replay(
	local, base, remote *object.Commit,
	remoteTree flatTree,
	localChanges, remoteChanges treeChanges,
	conflicts map[string]bool,
) (plumbing.Hash, error) {
	skip := make(map[string]bool, len(remoteChanges)+len(conflicts))
	for p := range remoteChanges {
		skip[p] = true
	}
	for p := range conflicts {
		skip[p] = true
	}

	want := applyChanges(remoteTree, localChanges, skip)
	wantHash, err := b.writeTree(want)
	if err != nil {
		return plumbing.ZeroHash, fmt.Errorf("build replayed tree: %w", err)
	}
	remoteTreeHash := remote.TreeHash
	if wantHash == remoteTreeHash {
		// Every local change was already on the remote or lost a conflict.
		return remote.Hash, nil
	}

	if chain, ok := firstParentChain(local, base); ok && len(chain) <= maxReplayCommits {
		head, treeHash, err := b.replayChain(chain, remote, remoteTree, skip)
		if err == nil && treeHash == wantHash {
			return head, nil
		}
		if err != nil {
			b.logger.Warn("per-commit replay failed, replaying as one commit", "err", err)
		}
	}

	var subjects strings.Builder
	fmt.Fprintf(&subjects, "snapshot-sidecar: replay local changes onto %s\n\nReplayed-From: %s\n",
		shortHash(remote.Hash.String()), local.Hash.String())
	return b.writeCommit(wantHash, remote.Hash, *b.signature(), subjects.String())
}

// replayChain creates one commit per local commit whose change survives skip.
func (b *gitBackend) replayChain(
	chain []*object.Commit, remote *object.Commit, remoteTree flatTree, skip map[string]bool,
) (plumbing.Hash, plumbing.Hash, error) {
	head, treeHash := remote.Hash, remote.TreeHash
	cur := remoteTree
	for _, c := range chain {
		var parent *object.Commit
		if c.NumParents() > 0 {
			p, err := c.Parent(0)
			if err != nil {
				return head, treeHash, fmt.Errorf("parent of %s: %w", c.Hash, err)
			}
			parent = p
		}
		before, err := flattenCommit(parent)
		if err != nil {
			return head, treeHash, err
		}
		after, err := flattenCommit(c)
		if err != nil {
			return head, treeHash, err
		}
		next := applyChanges(cur, diffTrees(before, after), skip)
		nextHash, err := b.writeTree(next)
		if err != nil {
			return head, treeHash, err
		}
		if nextHash == treeHash {
			continue // nothing of this commit survives
		}
		msg := strings.TrimRight(c.Message, "\n") + "\n\nReplayed-From: " + c.Hash.String() + "\n"
		head, err = b.writeCommit(nextHash, head, c.Author, msg)
		if err != nil {
			return head, treeHash, err
		}
		cur, treeHash = next, nextHash
	}
	return head, treeHash, nil
}

// firstParentChain lists the commits from base (exclusive) to head
// (inclusive), oldest first, following first parents. ok is false when the
// walk does not reach base (base reached through a second parent). A nil base
// (unrelated histories) walks to the root.
func firstParentChain(head, base *object.Commit) ([]*object.Commit, bool) {
	var chain []*object.Commit
	for c := head; ; {
		if base != nil && c.Hash == base.Hash {
			break
		}
		chain = append(chain, c)
		if len(chain) > maxReplayCommits {
			return nil, false
		}
		if c.NumParents() == 0 {
			if base != nil {
				return nil, false
			}
			break
		}
		p, err := c.Parent(0)
		if err != nil {
			return nil, false
		}
		c = p
	}
	slices.Reverse(chain)
	return chain, true
}

// conflictingPaths returns the local changes that cannot be applied over the
// remote: changed on both sides to different content, or — once applied —
// a file and a directory at the same path.
func conflictingPaths(remoteTree flatTree, local, remote treeChanges) map[string]bool {
	conflicts := map[string]bool{}
	for p, l := range local {
		if r, ok := remote[p]; ok && !sameEntry(l, r) {
			conflicts[p] = true
		}
	}
	// Path collisions. Excluding one change can expose another (the excluded
	// path no longer shadows it), so repeat until nothing new is found.
	for {
		skip := make(map[string]bool, len(remote)+len(conflicts))
		for p := range remote {
			skip[p] = true
		}
		for p := range conflicts {
			skip[p] = true
		}
		merged := applyChanges(remoteTree, local, skip)
		dirs := map[string]bool{}
		for p := range merged {
			for d := path.Dir(p); d != "."; d = path.Dir(d) {
				dirs[d] = true
			}
		}
		found := false
		for p, l := range local {
			if l == nil || skip[p] {
				continue
			}
			collides := dirs[p] // a file where the merged tree has a directory
			for d := path.Dir(p); d != "." && !collides; d = path.Dir(d) {
				_, collides = merged[d] // a directory where it has a file
			}
			if collides {
				conflicts[p] = true
				found = true
			}
		}
		if !found {
			return conflicts
		}
	}
}

func sameEntry(a, b *treeEntry) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

func sortedKeys(m map[string]bool) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// ── trees ────────────────────────────────────────────────────────────────────

// flattenCommit lists every non-directory entry of a commit's tree. A nil
// commit is the empty tree.
func flattenCommit(c *object.Commit) (flatTree, error) {
	out := flatTree{}
	if c == nil {
		return out, nil
	}
	tree, err := c.Tree()
	if err != nil {
		return nil, fmt.Errorf("read tree of %s: %w", c.Hash, err)
	}
	w := object.NewTreeWalker(tree, true, nil)
	defer w.Close()
	for {
		name, e, err := w.Next()
		if errors.Is(err, io.EOF) {
			return out, nil
		}
		if err != nil {
			return nil, fmt.Errorf("walk tree of %s: %w", c.Hash, err)
		}
		if e.Mode == filemode.Dir {
			continue
		}
		out[name] = treeEntry{Mode: e.Mode, Hash: e.Hash}
	}
}

// diffTrees returns what turns from into to.
func diffTrees(from, to flatTree) treeChanges {
	d := treeChanges{}
	for p, e := range from {
		t, ok := to[p]
		switch {
		case !ok:
			d[p] = nil
		case t != e:
			d[p] = &t
		}
	}
	for p, e := range to {
		if _, ok := from[p]; !ok {
			d[p] = &e
		}
	}
	return d
}

// applyChanges returns a copy of t with changes applied, except paths in skip.
func applyChanges(t flatTree, changes treeChanges, skip map[string]bool) flatTree {
	out := make(flatTree, len(t)+len(changes))
	for p, e := range t {
		out[p] = e
	}
	for p, e := range changes {
		if skip[p] {
			continue
		}
		if e == nil {
			delete(out, p)
		} else {
			out[p] = *e
		}
	}
	return out
}

type treeNode struct {
	files map[string]treeEntry
	dirs  map[string]*treeNode
}

// writeTree stores t as tree objects and returns the root hash. A path that
// needs a file and a directory at once is an error.
func (b *gitBackend) writeTree(t flatTree) (plumbing.Hash, error) {
	root := &treeNode{files: map[string]treeEntry{}, dirs: map[string]*treeNode{}}
	for p, e := range t {
		parts := strings.Split(p, "/")
		n := root
		for _, d := range parts[:len(parts)-1] {
			if _, clash := n.files[d]; clash {
				return plumbing.ZeroHash, fmt.Errorf("path %q is both a file and a directory", p)
			}
			child, ok := n.dirs[d]
			if !ok {
				child = &treeNode{files: map[string]treeEntry{}, dirs: map[string]*treeNode{}}
				n.dirs[d] = child
			}
			n = child
		}
		name := parts[len(parts)-1]
		if _, clash := n.dirs[name]; clash {
			return plumbing.ZeroHash, fmt.Errorf("path %q is both a file and a directory", p)
		}
		n.files[name] = e
	}
	return b.writeTreeNode(root)
}

func (b *gitBackend) writeTreeNode(n *treeNode) (plumbing.Hash, error) {
	entries := make([]object.TreeEntry, 0, len(n.files)+len(n.dirs))
	for name, e := range n.files {
		entries = append(entries, object.TreeEntry{Name: name, Mode: e.Mode, Hash: e.Hash})
	}
	for name, child := range n.dirs {
		h, err := b.writeTreeNode(child)
		if err != nil {
			return plumbing.ZeroHash, err
		}
		entries = append(entries, object.TreeEntry{Name: name, Mode: filemode.Dir, Hash: h})
	}
	// git orders tree entries by name, a directory sorting as if it ended
	// in "/".
	sortName := func(e object.TreeEntry) string {
		if e.Mode == filemode.Dir {
			return e.Name + "/"
		}
		return e.Name
	}
	sort.Slice(entries, func(i, j int) bool { return sortName(entries[i]) < sortName(entries[j]) })

	obj := b.repo.Storer.NewEncodedObject()
	if err := (&object.Tree{Entries: entries}).Encode(obj); err != nil {
		return plumbing.ZeroHash, fmt.Errorf("encode tree: %w", err)
	}
	h, err := b.repo.Storer.SetEncodedObject(obj)
	if err != nil {
		return plumbing.ZeroHash, fmt.Errorf("store tree: %w", err)
	}
	return h, nil
}

func (b *gitBackend) writeCommit(tree, parent plumbing.Hash, author object.Signature, msg string) (plumbing.Hash, error) {
	c := &object.Commit{
		Author:       author,
		Committer:    *b.signature(),
		Message:      msg,
		TreeHash:     tree,
		ParentHashes: []plumbing.Hash{parent},
	}
	obj := b.repo.Storer.NewEncodedObject()
	if err := c.Encode(obj); err != nil {
		return plumbing.ZeroHash, fmt.Errorf("encode commit: %w", err)
	}
	h, err := b.repo.Storer.SetEncodedObject(obj)
	if err != nil {
		return plumbing.ZeroHash, fmt.Errorf("store commit: %w", err)
	}
	return h, nil
}

// ── working tree ─────────────────────────────────────────────────────────────

// preservedDir, inside .git, receives what a checkout has to move out of the
// way but git does not track: ignored or untracked files and directories at
// (or above) a path the new tree adds, and a reader's local edits. Each
// checkout that moves anything gets its own timestamped subdirectory, and
// /debug/sync-status names it (lastPreserved). Never cleaned automatically.
const preservedDir = "snapshot-sidecar-preserved"

// gitPreserved describes the last checkout that moved files aside.
type gitPreserved struct {
	At    string   `json:"at"`
	Dir   string   `json:"dir"` // relative to the project directory
	Paths []string `json:"paths"`
}

func (b *gitBackend) newAside() *aside {
	b.stateMu.Lock()
	prev := b.state.LastPreserved
	b.stateMu.Unlock()
	return &aside{b: b, prev: prev, stamp: time.Now().UTC().Format("20060102T150405.000000000Z")}
}

// aside moves obstructions into one preserved directory, created on first use.
type aside struct {
	b     *gitBackend
	prev  *gitPreserved // the record before this checkout, kept if it preserves nothing
	stamp string
	paths []string
}

func (a *aside) dir() string {
	return filepath.Join(git.GitDirName, preservedDir, a.stamp)
}

// move renames the file or directory at abs (path p in the project) into
// the preserved directory and returns its new path. It counts as preserved
// until discard says otherwise.
func (a *aside) move(abs, p string) (string, error) {
	dest := filepath.Join(a.b.cfg.ProjectDir, a.dir(), filepath.FromSlash(p))
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		return "", fmt.Errorf("preserve %s: %w", p, err)
	}
	// Never rename over something already preserved.
	for n := 1; ; n++ {
		if _, err := os.Lstat(dest); errors.Is(err, fs.ErrNotExist) {
			break
		}
		dest = filepath.Join(a.b.cfg.ProjectDir, a.dir(), filepath.FromSlash(p)) + fmt.Sprintf("~%d", n)
	}
	if err := os.Rename(abs, dest); err != nil {
		return "", fmt.Errorf("preserve %s: %w", p, err)
	}
	a.paths = append(a.paths, p)
	a.b.recordPreserved(a) // on disk before anything else can go wrong
	return dest, nil
}

// discard drops p from the preserved set: its content was the old or new
// version (removed, when moved is set), or it went back into place.
func (a *aside) discard(moved, p string) {
	if moved != "" {
		_ = os.Remove(moved)
		root := filepath.Join(a.b.cfg.ProjectDir, a.dir())
		for d := filepath.Dir(moved); d != root && strings.HasPrefix(d, root); d = filepath.Dir(d) {
			if os.Remove(d) != nil {
				break // not empty
			}
		}
	}
	if i := slices.Index(a.paths, p); i >= 0 {
		a.paths = slices.Delete(a.paths, i, i+1)
		a.b.recordPreserved(a)
	}
}

// done removes this checkout's preserved directory if nothing stayed in it,
// and logs what did.
func (a *aside) done() {
	root := filepath.Join(a.b.cfg.ProjectDir, a.dir())
	if len(a.paths) == 0 {
		if !holdsFiles(root) {
			_ = os.RemoveAll(root)
		}
		return
	}
	tel.preserved.Add(context.Background(), int64(len(a.paths)))
	for _, p := range a.paths {
		a.b.logger.Warn("moved aside to make room for the remote version",
			"path", p, "to", filepath.ToSlash(filepath.Join(a.dir(), p)))
	}
}

// checkout moves the working tree from tree from to tree to, touching only
// the paths that differ. It returns what it moved aside.
//
// A writer first checks every tracked path to still hold its old (or already
// its new) version, and stops with errWorktreeChanged before writing anything
// if one does not: that is an edit in progress, which the next tick commits.
// Then each path is replaced on its own, guarded against the app writing it
// in the meantime: whatever is there is renamed away first and checked, and
// the new version is placed with a hard link, which fails instead of
// replacing a file that appeared in between. What is in the way but carries
// nothing git tracks — and on a reader, its own edits — is preserved (see
// preservedDir) instead of blocking the sync.
func (b *gitBackend) checkout(from, to flatTree, a *aside) error {
	changes := diffTrees(from, to)
	if len(changes) == 0 {
		return nil
	}
	paths := make([]string, 0, len(changes))
	for p := range changes {
		paths = append(paths, p)
	}
	sort.Strings(paths)

	if b.keepsLocal() {
		for _, p := range paths {
			if err := b.precheck(p, from, changes[p]); err != nil {
				return err
			}
		}
	}

	tmpDir := filepath.Join(b.cfg.ProjectDir, git.GitDirName, checkoutTmpDir)
	if err := os.MkdirAll(tmpDir, 0o755); err != nil {
		return fmt.Errorf("mkdir %s: %w", tmpDir, err)
	}

	// Deletions first (deepest first), so a directory that becomes a file
	// is emptied of tracked content by the time the file is written.
	for i := len(paths) - 1; i >= 0; i-- {
		p := paths[i]
		if changes[p] != nil {
			continue
		}
		if err := b.replacePath(p, from, nil, a); err != nil {
			return err
		}
	}
	for _, p := range paths {
		if changes[p] == nil {
			continue
		}
		if err := b.replacePath(p, from, changes[p], a); err != nil {
			return err
		}
	}
	return nil
}

// replacePath puts want (nil: nothing) at p, guarded as checkout describes.
//
// Order matters for what survives a failure or a crash at any point: the new
// version is written to a temp file first; whatever is in the way is then
// moved straight into this checkout's preserved directory (never into the
// temp directory, which is cleaned at start) and judged there; only content
// judged to be the old or new version is deleted.
func (b *gitBackend) replacePath(p string, from flatTree, want *treeEntry, a *aside) error {
	var old *treeEntry
	if e, ok := from[p]; ok {
		old = &e
	}
	if want != nil && want.Mode == filemode.Submodule {
		return nil // a gitlink is never checked out
	}
	target := b.diskPath(p)

	// Every parent must be a real directory. Lstat, so a symlinked parent
	// never leads a write — or a removal — outside the project directory.
	parts := strings.Split(p, "/")
	for i := 1; i < len(parts); i++ {
		d := strings.Join(parts[:i], "/")
		fi, err := os.Lstat(b.diskPath(d))
		if errors.Is(err, fs.ErrNotExist) {
			break
		}
		if err != nil {
			return fmt.Errorf("stat %s: %w", d, err)
		}
		if fi.IsDir() {
			continue
		}
		if want == nil {
			return nil // the tracked file is not there to remove
		}
		// Not tracked (a tracked one was deleted above, as the new tree
		// cannot hold it).
		if err := b.obstruction(d, false, a); err != nil {
			return err
		}
		break
	}

	var tmp string
	if want != nil {
		var err error
		if tmp, err = b.writeTmp(p, *want); err != nil {
			return err
		}
		defer func() { _ = os.Remove(tmp) }() // a no-op once placed
	}

	fi, err := os.Lstat(target)
	switch {
	case errors.Is(err, fs.ErrNotExist), errors.Is(err, syscall.ENOTDIR):
	case err != nil:
		return fmt.Errorf("stat %s: %w", p, err)
	case old == nil || fi.IsDir():
		if !fi.IsDir() && want != nil {
			// Already the new version: a checkout that was interrupted
			// placed it.
			done, err := b.holds(target, want)
			if err != nil {
				return err
			}
			if done {
				return nil
			}
		}
		// Untracked: a file the app created, ignored content, or what is
		// left in a directory that becomes a file.
		if err := b.obstruction(p, fi.IsDir(), a); err != nil {
			return err
		}
	default:
		// The tracked file: move it into the preserved directory and judge
		// it there, where the app can no longer change it.
		moved, err := a.move(target, p)
		if err != nil {
			return err
		}
		expected, err := b.holdsEither(moved, old, want)
		if err != nil {
			if placeNoReplace(moved, target) == nil {
				a.discard("", p)
			} // else it stays preserved, and recorded
			return err
		}
		switch {
		case expected:
			a.discard(moved, p)
		case b.keepsLocal():
			// Edited since the check: put it back and stop; the next tick
			// commits the edit. If it cannot go back it stays preserved.
			if err := placeNoReplace(moved, target); err == nil {
				a.discard("", p)
			}
			return errWorktreeChanged{path: p}
		}
		// A reader's own edit: stays preserved.
	}

	if want == nil {
		b.removeEmptyParents(target)
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
		return fmt.Errorf("mkdir for %s: %w", p, err)
	}
	if err := placeNoReplace(tmp, target); err != nil {
		if errors.Is(err, fs.ErrExist) {
			return errWorktreeChanged{path: p} // the app created p just now
		}
		return fmt.Errorf("place %s: %w", p, err)
	}
	return nil
}

// precheck is the writer's (and restore's) check before a checkout writes
// anything: p must hold its old or new version, and nothing local that a
// commit would take may stand where the new version goes. Ignored content in
// the way is fine (it is moved aside later); anything else stops the
// checkout untouched, to be committed and replayed on the next tick.
func (b *gitBackend) precheck(p string, from flatTree, want *treeEntry) error {
	if old, tracked := from[p]; tracked {
		ok, err := b.holdsEither(b.diskPath(p), &old, want)
		if err != nil {
			return err
		}
		if !ok {
			return errWorktreeChanged{path: p}
		}
		return nil
	}
	if want == nil {
		return nil
	}
	// An added path: check what is at it, or at a parent where the new tree
	// needs a directory.
	parts := strings.Split(p, "/")
	for i := 1; i <= len(parts); i++ {
		d := strings.Join(parts[:i], "/")
		fi, err := os.Lstat(b.diskPath(d))
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("stat %s: %w", d, err)
		}
		if i < len(parts) && fi.IsDir() {
			continue
		}
		if i < len(parts) {
			if _, tracked := from[d]; tracked {
				return nil // a tracked file this checkout deletes (checked on its own)
			}
		}
		if i == len(parts) && !fi.IsDir() {
			if done, err := b.holds(b.diskPath(d), want); err != nil || done {
				return err
			}
		}
		if fi.IsDir() && !holdsFiles(b.diskPath(d)) {
			return nil
		}
		ignored, err := b.allIgnored(d, fi.IsDir(), from)
		if err != nil {
			return err
		}
		if !ignored {
			return errWorktreeChanged{path: d}
		}
		return nil
	}
	return nil
}

// obstruction handles untracked content at p that the new tree needs the
// space of. Empty directories are removed. Ignored content, and anything on
// a reader, is moved aside. A writer — and restore, which may run on a
// writer's volume — stops on anything else (errWorktreeChanged): that is a
// file the app created and nobody committed yet; serve's writer commits it,
// so it goes through the conflict rule and reaches a branch instead of
// sitting unseen in .git.
func (b *gitBackend) obstruction(p string, isDir bool, a *aside) error {
	abs := b.diskPath(p)
	if isDir && !holdsFiles(abs) {
		if err := os.RemoveAll(abs); err != nil {
			return fmt.Errorf("remove empty %s: %w", p, err)
		}
		return nil
	}
	if b.keepsLocal() {
		ignored, err := b.allIgnored(p, isDir, nil)
		if err != nil {
			return err
		}
		if !ignored {
			return errWorktreeChanged{path: p}
		}
	}
	_, err := a.move(abs, p)
	return err
}

// allIgnored says whether p — every file in it, for a directory — is
// ignored by the project's .gitignore files, evaluated per directory as git
// does (a file below an excluded directory is ignored whatever else says).
//
// Files tracked in skip count as fine: a checkout deletes them and checks
// each on its own.
func (b *gitBackend) allIgnored(p string, isDir bool, skip flatTree) (bool, error) {
	scopes := map[string]*gitignore.Scope{}
	ignored := func(rel string, dir bool) (bool, error) {
		parts := strings.Split(rel, "/")
		// Clipped: go-git appends ".gitignore" to the directory path it is
		// given, which would otherwise overwrite the rest of parts.
		scope, err := b.ignoreScope(slices.Clip(parts[:len(parts)-1]), scopes)
		if err != nil {
			return false, err
		}
		return scope.Match(parts, dir), nil
	}
	if !isDir {
		return ignored(p, false)
	}
	all := true
	err := filepath.WalkDir(b.diskPath(p), func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(b.cfg.ProjectDir, path)
		if err != nil {
			return err
		}
		if _, tracked := skip[filepath.ToSlash(rel)]; tracked && !d.IsDir() {
			return nil
		}
		ok, err := ignored(filepath.ToSlash(rel), d.IsDir())
		if err != nil {
			return err
		}
		switch {
		case ok && d.IsDir():
			return filepath.SkipDir
		case !ok && !d.IsDir():
			all = false
			return filepath.SkipAll
		}
		return nil
	})
	if err != nil {
		return false, fmt.Errorf("scan %s: %w", p, err)
	}
	return all, nil
}

// ignoreScope returns the gitignore scope of the directory dir (path
// components from the project root), reading each .gitignore on the way.
func (b *gitBackend) ignoreScope(dir []string, cache map[string]*gitignore.Scope) (*gitignore.Scope, error) {
	dir = slices.Clone(dir) // kept by Descend's closure and by the patterns
	key := strings.Join(dir, "/")
	if s, ok := cache[key]; ok {
		return s, nil
	}
	var s *gitignore.Scope
	if len(dir) == 0 {
		// The rules commitDirty's go-git Add actually applies: the root
		// .gitignore and the worktree's own excludes. go-git v6.0.0-beta.2's
		// Status/Add do not honour .git/info/exclude (a file listed only
		// there is committed — TestInfoExcludeMatchesCommit), so neither
		// does this: "ignored" here must mean "a commit will never take it".
		root, err := gitignore.DirPatterns(b.wt.Filesystem(), nil)
		if err != nil {
			return nil, fmt.Errorf("read ignore rules: %w", err)
		}
		s = gitignore.NewScope(append(root, b.wt.Excludes...))
	} else {
		parent, err := b.ignoreScope(dir[:len(dir)-1], cache)
		if err != nil {
			return nil, err
		}
		if s, err = parent.Descend(dir, func() ([]gitignore.Pattern, error) {
			return gitignore.DirPatterns(b.wt.Filesystem(), dir)
		}); err != nil {
			return nil, err
		}
	}
	cache[key] = s
	return s, nil
}

// placeNoReplace moves src to dst unless dst exists (fs.ErrExist). A hard
// link is the portable create-if-absent; symlinks are renamed after the
// same check (a tiny window, symlinks are rare in a project).
func placeNoReplace(src, dst string) error {
	fi, err := os.Lstat(src)
	if err != nil {
		return err
	}
	if fi.Mode()&fs.ModeSymlink == 0 {
		if err := os.Link(src, dst); err == nil {
			return os.Remove(src)
		} else if errors.Is(err, fs.ErrExist) {
			return err
		}
		// No hard links on this filesystem: fall through to rename.
	}
	if _, err := os.Lstat(dst); err == nil {
		return fs.ErrExist
	}
	return os.Rename(src, dst)
}

// holdsFiles says whether a directory tree contains anything but directories.
func holdsFiles(dir string) bool {
	found := false
	_ = filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err != nil || !d.IsDir() {
			found = true
			return filepath.SkipAll
		}
		return nil
	})
	return found
}

func (b *gitBackend) diskPath(p string) string {
	return filepath.Join(b.cfg.ProjectDir, filepath.FromSlash(p))
}

// holdsEither says whether abs holds a or b (nil: does not exist).
func (b *gitBackend) holdsEither(abs string, a, c *treeEntry) (bool, error) {
	ok, err := b.holds(abs, a)
	if err != nil || ok {
		return ok, err
	}
	return b.holds(abs, c)
}

// holds says whether abs holds e (nil: does not exist). Only content and
// file-vs-symlink are compared; a gitlink always matches (never checked out).
func (b *gitBackend) holds(abs string, e *treeEntry) (bool, error) {
	fi, err := os.Lstat(abs)
	if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) {
		return e == nil || e.Mode == filemode.Submodule, nil
	}
	if err != nil {
		return false, fmt.Errorf("stat %s: %w", abs, err)
	}
	if e == nil {
		return false, nil
	}
	var content []byte
	switch e.Mode {
	case filemode.Submodule:
		return true, nil
	case filemode.Symlink:
		if fi.Mode()&fs.ModeSymlink == 0 {
			return false, nil
		}
		target, err := os.Readlink(abs)
		if err != nil {
			return false, fmt.Errorf("readlink %s: %w", abs, err)
		}
		content = []byte(target)
	default:
		if !fi.Mode().IsRegular() {
			return false, nil
		}
		content, err = os.ReadFile(abs)
		if err != nil {
			return false, fmt.Errorf("read %s: %w", abs, err)
		}
	}
	return b.blobHash(content) == e.Hash, nil
}

func (b *gitBackend) blobHash(content []byte) plumbing.Hash {
	obj := b.repo.Storer.NewEncodedObject()
	obj.SetType(plumbing.BlobObject)
	obj.SetSize(int64(len(content)))
	w, err := obj.Writer()
	if err != nil {
		return plumbing.ZeroHash
	}
	_, _ = w.Write(content)
	_ = w.Close()
	return obj.Hash()
}

// removeEmptyParents drops directories a removal left empty, up to the
// project root.
func (b *gitBackend) removeEmptyParents(target string) {
	for d := filepath.Dir(target); d != filepath.Clean(b.cfg.ProjectDir); d = filepath.Dir(d) {
		if err := os.Remove(d); err != nil {
			return // not empty (or already gone)
		}
	}
}

// writeTmp writes the blob for p into the checkout temp directory and
// returns the temp path.
func (b *gitBackend) writeTmp(p string, e treeEntry) (string, error) {
	tmpDir := filepath.Join(b.cfg.ProjectDir, git.GitDirName, checkoutTmpDir)
	blob, err := b.repo.BlobObject(e.Hash)
	if err != nil {
		return "", fmt.Errorf("read blob for %s: %w", p, err)
	}
	r, err := blob.Reader()
	if err != nil {
		return "", fmt.Errorf("read blob for %s: %w", p, err)
	}
	defer func() { _ = r.Close() }()

	if e.Mode == filemode.Symlink {
		var buf bytes.Buffer
		if _, err := buf.ReadFrom(r); err != nil {
			return "", fmt.Errorf("read symlink %s: %w", p, err)
		}
		tmp := filepath.Join(tmpDir, fmt.Sprintf("link-%d", time.Now().UnixNano()))
		if err := os.Symlink(buf.String(), tmp); err != nil {
			return "", fmt.Errorf("symlink %s: %w", p, err)
		}
		return tmp, nil
	}

	perm := os.FileMode(0o644)
	if e.Mode == filemode.Executable {
		perm = 0o755
	}
	f, err := os.CreateTemp(tmpDir, "new-*")
	if err != nil {
		return "", fmt.Errorf("create temp for %s: %w", p, err)
	}
	tmp := f.Name()
	_, werr := f.ReadFrom(r)
	if werr == nil {
		werr = f.Chmod(perm)
	}
	if cerr := f.Close(); werr == nil {
		werr = cerr
	}
	if werr != nil {
		_ = os.Remove(tmp)
		return "", fmt.Errorf("write %s: %w", p, werr)
	}
	return tmp, nil
}

// ── conflict record ──────────────────────────────────────────────────────────

func (b *gitBackend) recordConflict(c *gitConflict) {
	tel.conflicts.Add(context.Background(), 1)
	b.stateMu.Lock()
	b.state.LastConflict = c
	b.stateMu.Unlock()
	data, err := json.Marshal(c)
	if err == nil {
		err = b.writeGitFile(conflictFile, data)
	}
	if err != nil {
		b.logger.Warn("could not persist the conflict record", "err", err)
	}
	b.logger.Warn("conflict resolved: remote side kept, local side on a branch",
		"branch", c.Branch, "paths", strings.Join(c.Paths, ","))
}

// recordPreserved publishes and persists what checkout a keeps preserved.
// The persisted record is a log, one entry per checkout that kept anything
// (the most recent maxPreservedLog), so an earlier preserved directory never
// drops out of it; lastPreserved in /debug/sync-status is its last entry.
func (b *gitBackend) recordPreserved(a *aside) {
	dir := filepath.ToSlash(a.dir())
	b.stateMu.Lock()
	i := slices.IndexFunc(b.preservedLog, func(p gitPreserved) bool { return p.Dir == dir })
	switch {
	case len(a.paths) == 0 && i < 0:
		b.stateMu.Unlock()
		return
	case len(a.paths) == 0:
		b.preservedLog = slices.Delete(b.preservedLog, i, i+1)
	default:
		paths := slices.Clone(a.paths)
		sort.Strings(paths)
		entry := gitPreserved{At: time.Now().UTC().Format(time.RFC3339), Dir: dir, Paths: paths}
		if i >= 0 {
			b.preservedLog[i] = entry
		} else {
			b.preservedLog = append(b.preservedLog, entry)
		}
		if n := len(b.preservedLog); n > maxPreservedLog {
			b.preservedLog = slices.Delete(b.preservedLog, 0, n-maxPreservedLog)
		}
	}
	b.state.LastPreserved = nil
	if n := len(b.preservedLog); n > 0 {
		last := b.preservedLog[n-1]
		b.state.LastPreserved = &last
	}
	data, err := json.Marshal(b.preservedLog)
	b.stateMu.Unlock()
	if err == nil {
		err = b.writeGitFile(preservedFile, data)
	}
	if err != nil {
		b.logger.Warn("could not persist the preserved record", "err", err)
	}
}

// expectRef re-reads a ref after the sidecar moved it. go-git's ref writer
// drops the error of its final Close, which is where openRepo's wrapper
// fsyncs and renames; this is how such a failure still surfaces.
func (b *gitBackend) expectRef(name plumbing.ReferenceName, want plumbing.Hash) error {
	ref, err := b.repo.Reference(name, true)
	if err != nil {
		return fmt.Errorf("re-read %s: %w", name, err)
	}
	if ref.Hash() != want {
		return fmt.Errorf("%s is at %s after moving it to %s: the ref write did not land", name, ref.Hash(), want)
	}
	return nil
}

// cleanTmp removes the checkout temp directory a killed process may have
// left. It only ever holds files the sidecar wrote itself (new versions,
// index and ref temp files); what a checkout moves out of the way goes
// straight to the preserved directory.
func (b *gitBackend) cleanTmp() {
	_ = os.RemoveAll(filepath.Join(b.cfg.ProjectDir, git.GitDirName, checkoutTmpDir))
}

// preservedFile, inside .git, keeps the preserved log across restarts.
const preservedFile = "snapshot-sidecar-preserved.json"

// maxPreservedLog bounds the preserved log; the directories themselves stay.
const maxPreservedLog = 100

func (b *gitBackend) loadPreserved() {
	data, err := os.ReadFile(filepath.Join(b.cfg.ProjectDir, git.GitDirName, preservedFile))
	if err != nil {
		return
	}
	var log []gitPreserved
	if err := json.Unmarshal(data, &log); err != nil {
		b.logger.Warn("unreadable preserved record, starting a new one", "err", err)
		return
	}
	b.preservedLog = log
	if n := len(log); n > 0 {
		last := log[n-1]
		b.state.LastPreserved = &last
	}
}

// writeGitFile writes a sidecar record inside .git through a temp file and a
// rename, so a crash never leaves half a record.
func (b *gitBackend) writeGitFile(name string, data []byte) error {
	tmpDir := filepath.Join(b.cfg.ProjectDir, git.GitDirName, checkoutTmpDir)
	if err := os.MkdirAll(tmpDir, 0o755); err != nil {
		return err
	}
	f, err := os.CreateTemp(tmpDir, "record-*")
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if serr := f.Sync(); err == nil {
		err = serr
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Chmod(f.Name(), 0o644)
	}
	if err == nil {
		err = os.Rename(f.Name(), filepath.Join(b.cfg.ProjectDir, git.GitDirName, name))
	}
	if err != nil {
		_ = os.Remove(f.Name())
	}
	return err
}

// ── pending checkout ─────────────────────────────────────────────────────────

// checkoutFile, inside .git, exists while a checkout is under way: from the
// first write in the working tree until the branch has moved.
const checkoutFile = "snapshot-sidecar-checkout.json"

type pendingCheckout struct {
	From      string `json:"from"`
	To        string `json:"to"`
	Preserved string `json:"preserved"` // the checkout's preserved directory
}

func (b *gitBackend) writePendingCheckout(p pendingCheckout) error {
	data, err := json.Marshal(p)
	if err != nil {
		return err
	}
	return b.writeGitFile(checkoutFile, data)
}

func (b *gitBackend) clearPendingCheckout() {
	if err := os.Remove(filepath.Join(b.cfg.ProjectDir, git.GitDirName, checkoutFile)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		b.logger.Warn("could not clear the pending checkout record", "err", err)
	}
}

// finishPendingCheckout rolls back a checkout that stopped half-way (or died)
// before the branch moved, so that nothing it wrote is taken for a local
// edit. Runs before anything commits. A path that holds the new version goes
// back to the old one; a tracked path that is missing because the checkout
// moved it aside gets the moved copy back (it may be the app's edit). Paths
// holding anything else are the app's and stay as they are.
func (b *gitBackend) finishPendingCheckout() error {
	data, err := os.ReadFile(filepath.Join(b.cfg.ProjectDir, git.GitDirName, checkoutFile))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var p pendingCheckout
	if err := json.Unmarshal(data, &p); err != nil {
		b.logger.Warn("unreadable pending checkout record, dropping it", "err", err)
		b.clearPendingCheckout()
		return nil
	}
	head, err := b.repo.Head()
	if err != nil || head.Hash().String() != p.From {
		// The branch moved after all (the record outlived a finished
		// checkout), or history changed: nothing to roll back.
		b.clearPendingCheckout()
		return nil //nolint:nilerr // no head: nothing a rollback could restore
	}
	oldTree, newTree, err := b.pendingTrees(p)
	if err != nil {
		// The marker is synced to disk, the replayed objects it names are
		// not: after a crash they can be gone. Without them there is nothing
		// to roll back to, and keeping the record would stop every restore
		// and save for good. Drop it; the cost is that what the checkout had
		// written may be committed as a local edit.
		b.logger.Error("pending checkout names objects that cannot be read; dropping the record without a rollback",
			"from", p.From, "to", p.To, "err", err)
		b.clearPendingCheckout()
		return nil
	}

	back, undo := flatTree{}, flatTree{}
	for path := range diffTrees(oldTree, newTree) {
		var want *treeEntry
		if e, ok := newTree[path]; ok {
			want = &e
		}
		old, hadOld := oldTree[path]
		abs := b.diskPath(path)
		if _, err := os.Lstat(abs); errors.Is(err, fs.ErrNotExist) && hadOld {
			moved := filepath.Join(b.cfg.ProjectDir, filepath.FromSlash(p.Preserved), filepath.FromSlash(path))
			if _, err := os.Lstat(moved); err == nil {
				if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
					return err
				}
				if err := placeNoReplace(moved, abs); err != nil && !errors.Is(err, fs.ErrExist) {
					return errBlocked{fmt.Errorf("roll back the unfinished checkout: put %s back: %w", path, err)}
				}
				continue
			}
		}
		done, err := b.holds(abs, want)
		if err != nil {
			return errBlocked{fmt.Errorf("roll back the unfinished checkout: %w", err)}
		}
		if !done {
			continue // the old version, or the app's own content
		}
		if want != nil {
			back[path] = *want
		}
		if hadOld {
			undo[path] = old
		}
	}
	if len(back) > 0 || len(undo) > 0 {
		b.logger.Warn("rolling back a checkout that did not finish", "from", p.To, "to", p.From)
		a := b.newAside()
		err := b.checkout(back, undo, a)
		a.done()
		b.recordPreserved(a)
		if err != nil {
			var changed errWorktreeChanged
			if !errors.As(err, &changed) {
				err = errBlocked{fmt.Errorf("roll back the unfinished checkout: %w", err)}
			}
			return err
		}
	}
	b.clearPendingCheckout()
	return nil
}

// pendingTrees reads the two commits a pending checkout record names.
func (b *gitBackend) pendingTrees(p pendingCheckout) (flatTree, flatTree, error) {
	fromC, err := b.repo.CommitObject(plumbing.NewHash(p.From))
	if err != nil {
		return nil, nil, err
	}
	toC, err := b.repo.CommitObject(plumbing.NewHash(p.To))
	if err != nil {
		return nil, nil, err
	}
	oldTree, err := flattenCommit(fromC)
	if err != nil {
		return nil, nil, err
	}
	newTree, err := flattenCommit(toC)
	if err != nil {
		return nil, nil, err
	}
	return oldTree, newTree, nil
}

func (b *gitBackend) loadConflict() {
	data, err := os.ReadFile(filepath.Join(b.cfg.ProjectDir, git.GitDirName, conflictFile))
	if err != nil {
		return
	}
	var c gitConflict
	if json.Unmarshal(data, &c) == nil {
		b.state.LastConflict = &c
	}
}
