# snapshot-sidecar

A generic Kubernetes sidecar for persisting project directories, with two
interchangeable backends selected via `SNAPSHOT_BACKEND`:

- **`s3`** (default) — periodically (or on-demand) creates deduplicated tar.gz
  snapshots and uploads them to any S3-compatible backend (AWS S3, Cloudflare
  R2, MinIO, etc.). On startup, `restore` downloads the latest snapshot —
  giving stateless pods persistent project state without persistent volumes.
- **`git`** — the project directory is a working clone of a git remote (e.g. an
  in-cluster Gitea repo) that other writers may commit to as well. Save =
  commit + plain push; sync = fetch, and when the remote moved, replay local
  commits onto it. See [Git backend](#git-backend).

## How it works

```
┌─────────────────────────────────────────┐
│ Kubernetes Pod                          │
│                                         │
│  ┌──────────────┐  ┌─────────────────┐  │
│  │ Your App     │  │ snapshot-sidecar│  │
│  │              │◄─┤ (ConnectRPC)    │  │
│  │ /project     │  │ :8484           │  │
│  └──────┬───────┘  └────────┬────────┘  │
│         │ shared volume     │           │
│         └───────────────────┘           │
└─────────────────────────────────────────┘
                    │
                    │ S3 API
                    ▼
         S3-compatible storage
         (AWS, R2, MinIO, ...)
```

### Init container → sidecar pattern

1. **Init container** runs `snapshot-sidecar restore` — downloads and extracts
   the latest snapshot into the shared volume. Exits 0 even if no snapshot
   exists (first boot).
2. **Sidecar** runs `snapshot-sidecar serve` — exposes
   a [ConnectRPC](https://connectrpc.com/) service for on-demand snapshots, plus
   optional periodic auto-save and SIGTERM-triggered final save.

### Deduplication

Each snapshot is SHA-256 hashed. If the content hasn't changed since the last
upload, the upload is skipped. This makes frequent auto-save intervals cheap.

## Getting started

### Prerequisites

- Go 1.27+
- S3-compatible storage with a bucket

### Build

```bash
go build -o snapshot-sidecar .
```

### Run

```bash
# Restore latest snapshot (or start fresh if none exists)
S3_BUCKET=my-bucket snapshot-sidecar restore

# Run the sidecar server
S3_BUCKET=my-bucket snapshot-sidecar serve
```

### Docker

```bash
docker build -t snapshot-sidecar .
```

Pre-built images are available at `ghcr.io/fairtier/snapshot-sidecar`.

## Configuration

All configuration is via environment variables:

| Variable               | Default        | Description                          |
|------------------------|----------------|--------------------------------------|
| `SNAPSHOT_BACKEND`     | `s3`           | Persistence backend: `s3` or `git`   |
| `SNAPSHOT_PROJECT_DIR` | `/project`     | Directory to snapshot                |
| `AUTOSAVE_INTERVAL`    | `0` (disabled) | Auto-save interval (e.g. `5m`, `1h`) |
| `LISTEN_ADDR`          | `:8484`        | ConnectRPC server listen address     |
| `AUTH_TOKEN`           | (unset = open) | When set, RPC + debug endpoints require `Authorization: Bearer <token>`; gRPC health stays open for kubelet probes. Set it whenever the sidecar is reachable beyond its pod (e.g. published through an Ingress). |

**s3 backend:**

| Variable                | Default      | Description                                               |
|-------------------------|--------------|-----------------------------------------------------------|
| `S3_BUCKET`             | *(required)* | S3 bucket name                                            |
| `SNAPSHOT_PREFIX`       | `snapshots`  | S3 key prefix for snapshots                               |
| `SNAPSHOT_EXCLUDE_DIRS` | *(empty)*    | Comma-separated directories to exclude (e.g. `tmp,stage`) |

S3 credentials are read via the standard AWS SDK environment variables (
`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_ENDPOINT_URL`, `AWS_REGION`).

**git backend:**

| Variable           | Default                         | Description                                        |
|--------------------|---------------------------------|----------------------------------------------------|
| `GIT_REMOTE_URL`   | *(required)*                    | HTTP(S) remote URL                                 |
| `GIT_TOKEN`        | *(required)*                    | Access token (HTTP basic auth password)            |
| `GIT_USERNAME`     | `git`                           | HTTP basic auth username                           |
| `GIT_BRANCH`       | `main`                          | Branch to track                                    |
| `GIT_AUTHOR_NAME`  | `FairTier Autosave`             | Commit author name                                 |
| `GIT_AUTHOR_EMAIL` | `snapshot-sidecar@fairtier.com` | Commit author email                                |
| `SYNC_INTERVAL`    | `0` (disabled)                  | Sync interval (e.g. `10s`); see [Sync](#sync)      |

The token is passed in-process per request (pure-Go git via
[go-git](https://github.com/go-git/go-git)) — it is never written to
`.git/config` or disk. Ignore rules come from the repo's own `.gitignore`.

## Observability

The sidecar emits OpenTelemetry traces and metrics over **OTLP/HTTP**.
Export is off unless an endpoint is configured, so the defaults run fine
without a collector:

| Variable                       | Default        | Description                                          |
|--------------------------------|----------------|------------------------------------------------------|
| `OTEL_EXPORTER_OTLP_ENDPOINT`  | (unset = off)  | Collector base URL, e.g. `http://otel-collector:4318` |
| `OTEL_SERVICE_NAME`            | `snapshot-sidecar` | Reported `service.name`                          |
| `OTEL_RESOURCE_ATTRIBUTES`     | *(empty)*      | Extra resource attributes, e.g. `box.id=abc,env=prod` |
| `OTEL_SDK_DISABLED`            | `false`        | `true` forces export off even with an endpoint set   |

The signal-specific `OTEL_EXPORTER_OTLP_{TRACES,METRICS}_ENDPOINT`,
`OTEL_EXPORTER_OTLP_HEADERS` and the other standard OTLP variables are honoured
too — setting any endpoint variable turns export on. `service.version` is the
build's VCS stamp (same string as `snapshot-sidecar version`).

**Traces.** One span per operation, with the remote round-trips as children:

```
snapshot.v1.SnapshotService/TriggerSnapshot   (RPC, from the caller's trace)
└── snapshot.save        snapshot.backend, snapshot.trigger, snapshot.status, snapshot.key/hash
    └── git.push         git.branch, git.up_to_date | git.non_fast_forward
                         event: "push rejected: non-fast-forward, commit kept local"
    └── git.fetch, git.push  (remote moved: reconcile, see "Sync")
snapshot.sync            snapshot.sync.result, snapshot.git.state
├── git.fetch
└── git.push             (local side of a conflict, then the replayed branch)
snapshot.restore         snapshot.backend  (init container; git.adopt / snapshot.extract below)
```

`snapshot.trigger` says who asked: `rpc`, `autosave`, `shutdown` or `restore` —
so the SIGTERM save is distinguishable from a Console Save. An incoming
`traceparent` is trusted and becomes the parent span, so a save shows up inside
the caller's trace. Outcomes that are normal but interesting (dedup hit, busy
skip, non-fast-forward push, empty remote, first boot with no snapshot) are span
events, not errors — only real failures set the span's error status.

**Metrics.**

| Metric                     | Type      | Attributes                                    |
|----------------------------|-----------|-----------------------------------------------|
| `snapshot.save.duration`   | histogram | `snapshot.backend`, `snapshot.status`, `error.type` |
| `snapshot.sync.duration`   | histogram | `snapshot.sync.result`, `error.type`          |
| `snapshot.restore.duration`| histogram | `snapshot.backend`, `error.type`              |
| `snapshot.archive.size`    | histogram | `snapshot.backend` (s3)                       |
| `snapshot.archive.files`   | histogram | `snapshot.backend` (s3)                       |
| `snapshot.git.state`       | gauge     | `snapshot.git.state` (1 for the current state, 0 for the others) |
| `snapshot.git.conflicts`   | counter   | — (one per reconcile where both sides changed a path) |
| `snapshot.git.preserved`   | counter   | — (paths moved aside into `.git/snapshot-sidecar-preserved`) |

`error.type` is only attached on failure. The histograms' counts carry the
rates — e.g. `snapshot.save.duration` by `snapshot.status` gives created vs
unchanged vs conflict vs `remote_changed`, and `snapshot.sync.duration` by
`snapshot.sync.result` gives pulled vs rebased vs conflict vs blocked.
`diverged` is now a passing state that the next sync resolves; one that
persists for several sync intervals (with `lastError` set) means reconcile
cannot proceed. `increase(snapshot.git.conflicts)` > 0 means someone's edit
lost a conflict and sits on a conflict branch — worth telling them. The ConnectRPC handler also emits the
standard `rpc.server.*` metrics and spans.

## API

The sidecar exposes a ConnectRPC service (compatible with gRPC, gRPC-Web, and
Connect protocols):

| RPC               | Description                                                                                 |
|-------------------|---------------------------------------------------------------------------------------------|
| `TriggerSnapshot` | Create a snapshot immediately. Returns `created`, `unchanged`, `busy`, `conflict` or `remote_changed` (git: see [Save](#save)). |
| `ListSnapshots`   | List snapshots: S3 objects under the prefix, or git commits (newest first, capped at 50).   |

gRPC health checking is available via the standard `grpc.health.v1.Health`
service.

## Git backend

The project directory is a working clone; "snapshot" maps onto git verbs.
The clone is one of several writers to the remote: the app writes files on
disk, and other clients (a console, an API, a person in the git server's UI)
commit to the remote directly. The policy: **never force, never a merge
commit, never lose either side's version.**

- **restore** (init container) — open the existing clone, or *adopt* a plain
  directory: init, fetch, point the branch at the remote head, and materialize
  only files missing on disk. Existing local files are never overwritten —
  they become uncommitted modifications for the next save. On an empty remote,
  the directory content is committed and pushed as the initial import.
  An adoption this version interrupted is finished by the next restore (see
  below). An empty remote is never an error — including one recreated empty
  next to an adopted volume, which the next save pushes the project to. Fetch
  prunes, so a branch deleted on the remote is pushed again by the next save.
  Restore then runs one sync as a reader, so a clone left `diverged` by an
  earlier version is reconciled before the app starts.
- **save** — see [Save](#save).
- **sync** — see [Sync](#sync).

### Writers and readers

An instance with `AUTOSAVE_INTERVAL` set is a **writer**: it publishes the
app's edits, so its sync may commit the dirty tree to join a remote that
moved. An instance without it (a read-only replica, a pull-only checkout, the
`restore` init container) is a **reader**: it never commits on its own; its
SIGTERM save still commits anything left dirty, as before.

### Save

`TriggerSnapshot` / `AUTOSAVE_INTERVAL` / SIGTERM: commit the dirty working
tree (`.gitignore`-aware), then plain-push the tracked branch. If the push is
rejected because the remote moved, fetch and **reconcile** (below), then push
the replayed head. Statuses:

| Status           | Meaning |
|------------------|---------|
| `created`        | The local state is on the remote. |
| `unchanged`      | Nothing to save. |
| `busy`           | Another save/sync is running, or another git process holds `.git/index.lock`; retry. |
| `conflict`       | Saved, but a path changed on both sides: the remote version was kept, and the response's `conflictBranch` names the branch holding the local one (see [Conflict rule](#conflict-rule)). |
| `remote_changed` | The reconcile could not finish now (the working tree changed under it, or the remote moved again); the commit stays local and the next sync finishes it. If a conflict was already resolved before the push failed, `conflictBranch` is set as for `conflict`: the next save may report `created`, so this is the answer that names the branch. |

### Sync

Every `SYNC_INTERVAL`: fetch, then compare the local branch with the remote
from refs alone. If the remote did not move (in sync, or only local commits
or edits), nothing else happens — an idle tick is one ref advertisement, no
working-tree scan, no index write, so a short interval (10 s) is cheap. If the
remote moved:

1. A writer commits its dirty tree. This is what makes a remote edit reach
   the app within one interval even while the app has unsaved-to-remote
   edits, instead of waiting for the next autosave.
2. **Reconcile.** Take the merge base of the local and remote heads and the
   net change on each side per path. Replay each local commit onto the remote
   head (one new commit per local commit, original message plus a
   `Replayed-From:` trailer) with only the paths the remote did not change.
   A path changed on both sides to different content — or a local file where
   the remote now has a directory, or the other way round — is a
   **conflict**: see [Conflict rule](#conflict-rule).
3. Take `.git/index.lock`, then move the working tree from the old head to
   the new one, touching only the paths that differ.
   - A writer (and `restore`) first checks every tracked path to still hold
     its old (or already its new) version, and every added path to be free
     of anything a commit would take (a non-ignored file, at the path or
     where the new tree needs a directory). If not, the app is editing right
     now: the sync stops before writing anything, with result `blocked`, and
     the next tick commits that work and tries again.
   - `.git/snapshot-sidecar-checkout.json` records the checkout from its first
     write until the branch has moved. If the checkout stops half-way or the
     process dies, the next save, sync or restore first **rolls it back**
     (paths holding the new version get the old one again; a tracked file it
     had moved aside is put back) before anything is committed — otherwise a
     writer would commit the half-written remote version as its own edit,
     and undo a later remote revert of it. A rollback that cannot write
     reports `blocked` and is retried; restore still exits 0. If a crash lost
     the commits the record names (git objects are not synced to disk, the
     record is), the record is dropped with an error log and no rollback:
     the half-written content may then be committed as an edit, which beats
     a pod that never starts.
   - Each path is then replaced on its own. The new version is written to a
     temp file inside `.git` first. Whatever is at the path is then renamed
     into this checkout's preserved directory (below) and judged there, where
     the app can no longer change it: content that is the old or new version
     is deleted, anything else stays preserved. Last, the new version is
     placed with a hard link, which fails rather than replace a file the app
     created in between. So the app never reads a half-written file, but its
     file watcher does see a path vanish for an instant and come back. A
     crash or failure at any step leaves the old content either in place or
     preserved, never only in a temp file (the temp directory is emptied at
     start and only ever holds what the sidecar wrote itself). One window is
     inherent: a write by a process that opened the file before it was moved
     can land in the moved copy just before it is judged and deleted.
   - **Ignored** content in the way — an ignored file at (or above) a path the
     new tree adds, ignored files left in a directory that becomes a file —
     is **moved aside** into `.git/snapshot-sidecar-preserved/<timestamp>/`
     rather than blocking the sync forever (nothing could ever commit it
     away). Reported as `lastPreserved`; every checkout that kept something
     is logged in `.git/snapshot-sidecar-preserved.json` (the last 100
     entries, written through a temp file as each path is moved, so the log
     survives a crash and a restart) and counted in
     `snapshot.git.preserved`; the directory is never cleaned automatically.
     A path an interrupted checkout already placed is accepted as done.
     This happens when someone commits a path the repo's `.gitignore` covers
     through an API that does not read `.gitignore`. If that path is one the
     deployment overlays at start (a platform-managed config file), the
     remote's version is served until the next restart overlays it again,
     and on a writer the two then alternate on every restart — keep such
     paths out of the repository.
   - A **non-ignored** untracked file in the way on a writer is a file the app
     created after the sync committed: the sync stops (`blocked`), the next
     tick commits it, and the conflict rule puts it on a conflict branch.
4. Move the branch and the index, release the lock, and plain-push. The new
   head descends from the remote head, so this is a fast-forward unless the
   remote moved again, in which case the next tick repeats the reconcile. A
   push that fails for another reason leaves the commits local (`lastError`)
   for the next save or sync.

A reader skips step 1 and never commits. Its uncommitted edits on paths the
remote did not change stay as they are. An edit or file of its own in the way
of the remote is moved aside like ignored content (a reader authors nothing,
so this is never someone's work to publish) and the pull goes on.

`restore` is the exception: it runs as a reader (the init container has no
`AUTOSAVE_INTERVAL`) but may be on a writer's volume, holding what the app
had not committed when the pod died. So it never commits and never moves
local work aside — an uncommitted edit of a tracked file, or a new
non-ignored file, in the way of the remote stops it (`blocked`, exit 0), and
serve's writer then commits that work and puts it through the conflict rule.
Only ignored content is moved aside by `restore`.

"Ignored" means what a commit will never take: the `.gitignore` files and the
worktree's excludes, as go-git's `Add` applies them. go-git does not honour
`.git/info/exclude`, so a file listed only there is committed like any other.

Ref moves (the commit, the branch reset, the conflict branch) are re-read
after they are written, so a failed ref write surfaces as an error instead of
being taken for done.

Every step that stops for a reason a later attempt can clear (an edit in
progress, a failed write in the working tree, the conflict branch not
reaching the remote) is the result `blocked` with `lastError`, not a failure:
`restore` still exits 0 and the app starts; `serve` retries every interval.
Only failing to reach the remote or to read the repository is an error. If
the checkout stops half-way, the paths it already wrote hold the new version,
which the next attempt accepts as done.

`snapshot.sync.result`: `up-to-date`, `pulled` (fast-forward), `rebased`
(local commits replayed), `conflict`, `blocked`, `skipped` (remote did not
move but local commits are unpushed — that is save's job — or
`.git/index.lock` was held).

### Conflict rule

When a path changed on both sides:

1. The local head is pushed to `conflict/<branch>/<short sha>` **first**. It
   holds every conflicting path in its local version (and the rest of the
   local state). If that push fails, nothing else happens and the sync
   retries. The conflict is recorded as soon as this push succeeded, so it is
   on record even if the checkout is interrupted. (An attempt that then
   stops and is retried after a new local edit pushes a second branch; old
   conflict branches are never deleted by the sidecar.)
2. The tracked branch keeps the **remote** version of each conflicting path;
   every other local change is replayed as usual. The working tree follows.
3. The conflict is recorded in `/debug/sync-status` as `lastConflict` (time,
   branch, both heads, paths; kept in `.git/snapshot-sidecar-conflict.json`
   across restarts) and counted in `snapshot.git.conflicts`.

Why the remote side: a commit on the remote was an explicit save that its
author was told succeeded — other clients already read it, and a read-only
replica may already serve it. The local side is whatever the app had on disk
when the sync looked, never acknowledged to anyone. Keeping the remote side
never rewrites published history (no force push), and taking the local side
would silently undo a save someone was told had landed. The local version is
one branch away, in the git server's UI, to copy back by whoever owns the
edit. No resolution needs shell access.

One thing the rule cannot prevent: an editor that still has the file open
with the local version (Rill Developer's code editor does) writes it again
on the next keystroke there, and that write is an ordinary new edit, saved
as such.

### Sharing `.git` with the git CLI

The app may run git on the same repository (e.g. a `git status` in its UI).
go-git writes `.git/index` and ref files (`HEAD`, `refs/…`) in place and
ignores git's lock, so a concurrent CLI could read a half-written index or an
empty branch ref, or rename a stale index refresh over a new one. The sidecar
therefore opens the repository through a filesystem wrapper that writes the
index and refs to a temp file and renames it into place (an index is only
renamed if its trailing checksum matches, or is all zeros under
`index.skipHash`; the old one stays otherwise), and
holds `.git/index.lock` (O_EXCL, like git) around every index write and
checkout; the CLI's opportunistic refresh backs off while it is held. A lock
held by another process makes a save return `busy` and a sync `skipped`
(after a 2 s wait). A lock older than two minutes is taken for a killed
process's leftover and removed — a human's `git commit` that keeps its
editor open longer than that loses its lock and fails. Objects and
packed-refs need no guard: go-git writes them through temp files and renames.
The wrapper takes no `<ref>.lock`, so a git CLI that updates refs (`git
commit`, `git pull`) at the same moment as the sidecar can still lose one of
the two updates — the CLI's `git status`, which only reads, is what the app
runs.
Under a stress test (sync and save in a loop while `git status`,
`git rev-parse HEAD` and `git log` run continuously on the same `.git`) the
CLI saw no errors and `git fsck --strict` stayed clean.

### Sync status

`GET /debug/sync-status` (same port) returns the current relation to the
remote as JSON:

```json
{"state": "in-sync", "head": "…", "remoteHead": "…", "lastFetch": "…",
 "lastSyncResult": "conflict",
 "lastPreserved": {"at": "…", "dir": ".git/snapshot-sidecar-preserved/…",
                   "paths": ["rill.yaml"]},
 "lastConflict": {"at": "…", "branch": "conflict/main/0123456789ab",
                  "localHead": "…", "remoteHead": "…",
                  "paths": ["dashboards/d.yaml"], "resolution": "remote"}}
```

`state` is one of `in-sync`, `dirty` (uncommitted local changes), `ahead`
(unpushed local commits), `behind` (remote commits not yet pulled),
`diverged` (both — the next sync or save reconciles it), or `unborn` (the
local branch has no commits while the remote branch has some). `lastError`
says why the last sync could not finish, if it could not.

`unborn` means an adoption never finished. `restore` writes
`.git/snapshot-sidecar-adopting` right after `git init` and removes it only
after the last step (branch pointed at the remote commit, index loaded,
missing files written — or the initial import committed). `restore` never
exits 0 while the marker exists, so the app has not run, and **the next
`restore` finishes the adoption by itself** with the same steps. None of them
overwrites a local file, and a branch that already has a commit is never
moved. So a `restore` that ran before the git server answered, or died
half-way through writing the files (full disk, eviction), is finished on the
retry instead of starting the app on a partial tree whose missing files the
next save would push as deletions. While the adoption cannot proceed (the git
server is unreachable, a file cannot be written), `restore` keeps exiting
non-zero.

Without the marker, an incomplete adoption is **not** resumed: a `.git` whose
branch has no commit next to a remote branch, or whose branch has a commit
but no index, was left by a version that had no marker, and the app may already have run on
the partial project and written its own files. Finishing the adoption would
keep those as local modifications, and the next save would push them over the
customer's project as a fast-forward. `restore` fails with an error that
names the remote commit and points here. (An unborn branch with no branch on
the remote has nothing to overwrite: it gets the initial import, as a fresh
adoption does.)

**Manual recovery** for such a volume — an app may already have run on an
incomplete adoption. Do **not** just delete `<PROJECT_DIR>/.git` and
restart: the app has probably created its own scaffold files, adoption keeps
them as local modifications, and the next save pushes that scaffold over the
customer's project on the remote. Instead either delete the whole volume and
restart (everything comes back from the remote), or first move every file the
app created aside, then delete `.git` and restart. If that pod has already
saved, its commit is an unrelated root commit — the clone reads `diverged`,
and the next sync reconciles the two unrelated histories like any other:
every path both sides have with different content is a conflict (the remote
version is kept, the clone's on its conflict branch), and files only the
clone has are added. Check the conflict branch for what, if anything, belongs
in the project.

### Example with `buf curl`

```bash
buf curl --protocol connect \
  http://localhost:8484/snapshot.v1.SnapshotService/TriggerSnapshot
```

## Kubernetes example

```yaml
initContainers:
  - name: restore
    image: ghcr.io/fairtier/snapshot-sidecar:latest
    args: [ "restore" ]
    env:
      - name: S3_BUCKET
        value: my-bucket
      - name: SNAPSHOT_PROJECT_DIR
        value: /project
    envFrom:
      - secretRef:
          name: s3-credentials
    volumeMounts:
      - name: project
        mountPath: /project

containers:
  - name: app
    image: my-app:latest
    volumeMounts:
      - name: project
        mountPath: /project

  - name: snapshot
    image: ghcr.io/fairtier/snapshot-sidecar:latest
    args: [ "serve" ]
    env:
      - name: S3_BUCKET
        value: my-bucket
      - name: SNAPSHOT_PROJECT_DIR
        value: /project
      - name: AUTOSAVE_INTERVAL
        value: "5m"
    envFrom:
      - secretRef:
          name: s3-credentials
    volumeMounts:
      - name: project
        mountPath: /project
    ports:
      - containerPort: 8484
        name: grpc

volumes:
  - name: project
    emptyDir: { }
```

## Snapshot format

- Snapshots are stored as `{prefix}/{timestamp}-{hash}.tar.gz`
- A `{prefix}/latest.json` marker tracks the current snapshot key and hash
- Snapshots are buffered entirely in memory before upload. Ensure the sidecar
  container has sufficient memory for your project directory size.
- Symlinks are not preserved; only regular files and directories are included.
- Directories listed in `SNAPSHOT_EXCLUDE_DIRS` are excluded from snapshots

## Proto

The service is defined in [`proto/snapshot.proto`](proto/snapshot.proto). To
regenerate Go stubs:

```bash
buf generate
```

Requires: [buf](https://buf.build/), `protoc-gen-go`, `protoc-gen-connect-go`

## License

Apache 2.0 — see [LICENSE](LICENSE)
