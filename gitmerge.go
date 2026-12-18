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
//     that differ between them, and only if each still holds what L or N says
//     — an edit that landed on disk meanwhile stops the reconcile before
//     anything is written (it is committed and replayed on the next tick).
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

// errWorktreeChanged stops a reconcile before it writes anything: a path it
// has to replace holds content that is neither the old nor the new version —
// someone is editing it right now.
type errWorktreeChanged struct{ path string }

func (e errWorktreeChanged) Error() string {
	return fmt.Sprintf("%s changed on disk during the sync; it is picked up on the next one", e.path)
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
				return res, err
			}
			conflict = &gitConflict{
				At:         time.Now().UTC().Format(time.RFC3339),
				Branch:     branch,
				LocalHead:  local.Hash.String(),
				RemoteHead: remote.Hash.String(),
				Paths:      sortedKeys(conflicts),
				Resolution: "remote",
			}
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

	if err := b.checkout(localTree, targetTree); err != nil {
		var changed errWorktreeChanged
		if errors.As(err, &changed) {
			return reconcileResult{Result: "blocked", Head: local.Hash}, err
		}
		return res, err
	}

	release, err := b.lockIndex()
	if err != nil {
		return res, err
	}
	// MixedReset moves the branch and loads the index; the working tree
	// already matches.
	err = b.wt.Reset(&git.ResetOptions{Mode: git.MixedReset, Commit: target})
	release()
	if err != nil {
		return res, fmt.Errorf("move branch to %s: %w", target, err)
	}
	res.Head = target
	res.Conflict = conflict
	if conflict != nil {
		b.recordConflict(conflict)
	}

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
		return res, fmt.Errorf("push: %w", perr)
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

// checkout moves the working tree from tree from to tree to. Only paths that
// differ are touched, and only after every one of them was checked to hold
// either its old or its new version: anything else is an edit made after the
// sync looked, and errWorktreeChanged stops the checkout before a single
// file is written. Accepting the new version too makes a checkout that died
// half-way finish on the next try.
func (b *gitBackend) checkout(from, to flatTree) error {
	changes := diffTrees(from, to)
	if len(changes) == 0 {
		return nil
	}
	paths := make([]string, 0, len(changes))
	for p := range changes {
		paths = append(paths, p)
	}
	sort.Strings(paths)

	for _, p := range paths {
		var old *treeEntry
		if e, ok := from[p]; ok {
			old = &e
		}
		okOld, err := b.diskMatches(p, old)
		if err != nil {
			return err
		}
		if !okOld && old == nil {
			// A directory where the new tree has a file is fine when this
			// checkout removes everything in it.
			okOld, err = b.emptiedBy(p, from, changes)
			if err != nil {
				return err
			}
		}
		if okOld {
			continue
		}
		okNew, err := b.diskMatches(p, changes[p])
		if err != nil {
			return err
		}
		if !okNew {
			return errWorktreeChanged{path: p}
		}
	}

	// Deletions first (deepest first), so a directory that becomes a file
	// is empty by the time the file is written.
	for i := len(paths) - 1; i >= 0; i-- {
		p := paths[i]
		if changes[p] != nil {
			continue
		}
		if err := b.removePath(p); err != nil {
			return err
		}
	}
	for _, p := range paths {
		e := changes[p]
		if e == nil {
			continue
		}
		if err := b.writePath(p, *e); err != nil {
			return err
		}
	}
	return nil
}

func (b *gitBackend) diskPath(p string) string {
	return filepath.Join(b.cfg.ProjectDir, filepath.FromSlash(p))
}

// diskMatches says whether path p on disk holds e (nil: does not exist).
// Only content and file-vs-symlink are compared, as a gitlink is never
// checked out.
func (b *gitBackend) diskMatches(p string, e *treeEntry) (bool, error) {
	fi, err := os.Lstat(b.diskPath(p))
	if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) {
		return e == nil || e.Mode == filemode.Submodule, nil
	}
	if err != nil {
		return false, fmt.Errorf("stat %s: %w", p, err)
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
		target, err := os.Readlink(b.diskPath(p))
		if err != nil {
			return false, fmt.Errorf("readlink %s: %w", p, err)
		}
		content = []byte(target)
	default:
		if !fi.Mode().IsRegular() {
			return false, nil
		}
		content, err = os.ReadFile(b.diskPath(p))
		if err != nil {
			return false, fmt.Errorf("read %s: %w", p, err)
		}
	}
	return b.blobHash(content) == e.Hash, nil
}

// emptiedBy says whether p is a directory on disk holding only tracked paths
// that changes deletes (each of which checkout verifies on its own).
func (b *gitBackend) emptiedBy(p string, from flatTree, changes treeChanges) (bool, error) {
	root := b.diskPath(p)
	fi, err := os.Lstat(root)
	if err != nil || !fi.IsDir() {
		return false, nil //nolint:nilerr // not a directory: not this case
	}
	ok := true
	err = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(b.cfg.ProjectDir, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		e, deleted := changes[rel]
		if _, tracked := from[rel]; !tracked || !deleted || e != nil {
			ok = false
			return filepath.SkipAll
		}
		return nil
	})
	if err != nil {
		return false, fmt.Errorf("scan %s: %w", p, err)
	}
	return ok, nil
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

func (b *gitBackend) removePath(p string) error {
	target := b.diskPath(p)
	if err := os.Remove(target); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("remove %s: %w", p, err)
	}
	// Drop directories the removal left empty, up to the project root.
	for d := filepath.Dir(target); d != filepath.Clean(b.cfg.ProjectDir); d = filepath.Dir(d) {
		if err := os.Remove(d); err != nil {
			break // not empty (or already gone)
		}
	}
	return nil
}

func (b *gitBackend) writePath(p string, e treeEntry) error {
	if e.Mode == filemode.Submodule {
		return nil
	}
	target := b.diskPath(p)
	if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
		return fmt.Errorf("mkdir for %s: %w", p, err)
	}
	blob, err := b.repo.BlobObject(e.Hash)
	if err != nil {
		return fmt.Errorf("read blob for %s: %w", p, err)
	}
	r, err := blob.Reader()
	if err != nil {
		return fmt.Errorf("read blob for %s: %w", p, err)
	}
	defer func() { _ = r.Close() }()

	tmpDir := filepath.Join(b.cfg.ProjectDir, git.GitDirName, checkoutTmpDir)
	if err := os.MkdirAll(tmpDir, 0o755); err != nil {
		return fmt.Errorf("mkdir %s: %w", tmpDir, err)
	}

	if e.Mode == filemode.Symlink {
		var buf bytes.Buffer
		if _, err := buf.ReadFrom(r); err != nil {
			return fmt.Errorf("read symlink %s: %w", p, err)
		}
		tmp := filepath.Join(tmpDir, fmt.Sprintf("link-%d", time.Now().UnixNano()))
		if err := os.Symlink(buf.String(), tmp); err != nil {
			return fmt.Errorf("symlink %s: %w", p, err)
		}
		if err := os.Rename(tmp, target); err != nil {
			_ = os.Remove(tmp)
			return fmt.Errorf("place symlink %s: %w", p, err)
		}
		return nil
	}

	perm := os.FileMode(0o644)
	if e.Mode == filemode.Executable {
		perm = 0o755
	}
	f, err := os.CreateTemp(tmpDir, "file-*")
	if err != nil {
		return fmt.Errorf("create temp for %s: %w", p, err)
	}
	tmp := f.Name()
	_, werr := f.ReadFrom(r)
	if werr == nil {
		werr = f.Chmod(perm)
	}
	if cerr := f.Close(); werr == nil {
		werr = cerr
	}
	if werr == nil {
		werr = os.Rename(tmp, target)
	}
	if werr != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("write %s: %w", p, werr)
	}
	return nil
}

// ── conflict record ──────────────────────────────────────────────────────────

func (b *gitBackend) recordConflict(c *gitConflict) {
	tel.conflicts.Add(context.Background(), 1)
	b.stateMu.Lock()
	b.state.LastConflict = c
	b.stateMu.Unlock()
	data, err := json.Marshal(c)
	if err == nil {
		err = os.WriteFile(filepath.Join(b.cfg.ProjectDir, git.GitDirName, conflictFile), data, 0o644)
	}
	if err != nil {
		b.logger.Warn("could not persist the conflict record", "err", err)
	}
	b.logger.Warn("conflict resolved: remote side kept, local side on a branch",
		"branch", c.Branch, "paths", strings.Join(c.Paths, ","))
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
