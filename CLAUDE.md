# snapshot-sidecar - Project Guide

## What is this

A generic Kubernetes sidecar for persisting project directories with two
backends (`SNAPSHOT_BACKEND=s3|git`): S3 tar.gz snapshots, or a git working
clone shared with other writers (save = commit + plain push; sync = fetch and,
when the remote moved, replay local commits onto it; never force, never a
merge commit, a same-path conflict keeps the remote version and pushes the
local one to a conflict branch). Two subcommands: `restore` (init container, downloads the
latest snapshot / adopts the clone) and `serve` (sidecar, ConnectRPC server
with on-demand + periodic + SIGTERM snapshots). See [README.md](README.md)
for full documentation.

## Build & Test

```bash
# Build
go build -o snapshot-sidecar .

# Run tests (git backend tests use in-process file remotes — no git binary,
# no network; gitmerge_test.go runs two writers against one bare remote)
go test -race -count=1 ./...

# Lint
golangci-lint run
```

## Architecture

Small Go binary, one file per concern:

- `main.go` — subcommand dispatch, `envConfig`, backend selection, the shared
  serve loop (ConnectRPC + gRPC health + autosave + SIGTERM final save). The
  `backend` interface = `SnapshotServiceHandler` + `save(ctx)`.
- `s3.go` — `snapshotter`: tar/gzip creation, SHA-256 deduplication, S3
  upload, `latestMarker` (latest.json) management, tar.gz restore.
- `git.go` — `gitBackend`: adopt/restore, commit+push save (non-fast-forward
  → reconcile, then push), the sync loop (`SYNC_INTERVAL`; idle ticks compare
  refs only), `GET /debug/sync-status`. Pure-Go git via go-git v6; the token
  travels in-process (`ClientOptions`/`WithHTTPAuth`), never touching
  `.git/config`. Writer (`AUTOSAVE_INTERVAL` set) vs reader decides whether
  sync may commit.
- `gitmerge.go` — `reconcile`: merge base, per-path change sets, conflict
  detection, conflict branch push, per-commit replay (tree/commit objects
  built directly — go-git has no rebase), and the guarded working-tree
  checkout (rename-away + check, hard-link placement, untracked obstructions
  moved to `.git/snapshot-sidecar-preserved`). Content-level stops are
  `errWorktreeChanged`/`errBlocked` — reported, never fatal to restore. See
  README "Sync" and "Conflict rule".
- `gitindex.go` — sharing `.git` with the git CLI: `openRepo` (atomic index
  and ref writes via a billy wrapper that hides ReadAndWriteCapability) and
  `lockIndex` (`.git/index.lock`). Always open the repository through
  `openRepo`.
- `otel.go` — OpenTelemetry: SDK setup (OTLP/HTTP, off unless
  `OTEL_EXPORTER_OTLP_ENDPOINT` is set), the shared instrument set (`tel`),
  attribute keys, and the `withTrigger`/`triggerFrom` context tag that tells
  an RPC save apart from an autosave/SIGTERM one. Instruments hang off the
  OTel *global* providers, which delegate once the SDK is installed — so
  `tel` is safe to build at package init and in tests that never call
  `setupOTel`. Backends add spans/metrics inline; see README for the
  span tree and metric list.

Subcommands:

- **`serve`** — Starts an h2c HTTP server (native `http.Protocols`, no
  x/net/h2c) with ConnectRPC (`SnapshotService`) and gRPC health check. On
  SIGTERM, creates a final snapshot before shutting down. Optional periodic
  auto-save via `AUTOSAVE_INTERVAL`; git backend also runs the sync loop.
- **`restore`** — Populates the project dir: downloads + extracts the latest
  S3 snapshot, or opens/adopts the git clone (existing local files are never
  overwritten; an adoption interrupted while `.git/snapshot-sidecar-adopting`
  exists is resumed on the next run; WITHOUT the marker, an unborn branch
  next to a remote branch or a missing index fails loudly — see README
  "Manual recovery").
  Exits 0 if there is nothing to restore (first boot).

## Proto

Service defined in [`proto/snapshot.proto`](proto/snapshot.proto). Generated Go
stubs in `proto/snapshot/v1/`. Regenerate with:

```bash
buf generate
```

Requires: [buf](https://buf.build/), `protoc-gen-go`, `protoc-gen-connect-go`

NOTE: `TriggerSnapshotResponse.status` is a free-form string — new statuses
(like `remote_changed`, `conflict`) do NOT require a proto change. fairtier.com's
platform_api vendors a superset of this proto; if you DO change the proto,
that copy must be updated in lockstep.

## Configuration

All via environment variables — see [README.md](README.md) for the full table.
S3 credentials use standard AWS SDK env vars (`AWS_ACCESS_KEY_ID`,
`AWS_SECRET_ACCESS_KEY`, `AWS_ENDPOINT_URL`, `AWS_REGION`); the git backend
uses `GIT_REMOTE_URL`/`GIT_TOKEN` (+ optional `GIT_BRANCH`, `GIT_USERNAME`,
`GIT_AUTHOR_*`, `SYNC_INTERVAL`; `AUTOSAVE_INTERVAL` also makes it a writer). Telemetry uses the standard `OTEL_*` env
vars and stays off until an OTLP endpoint is set.

## CI

- `.github/workflows/ci.yml` — lint + test on push/PR
- `.github/workflows/release.yml` — Docker build to GHCR on `v*` tags

## Dependencies

| Package                        | Purpose                     |
|--------------------------------|-----------------------------|
| `connectrpc.com/connect`       | ConnectRPC framework        |
| `connectrpc.com/grpchealth`    | gRPC health checking        |
| `github.com/aws/aws-sdk-go-v2` | S3 client                   |
| `github.com/go-git/go-git/v6`  | Pure-Go git (git backend)   |
| `google.golang.org/protobuf`   | Protobuf runtime            |
| `go.opentelemetry.io/otel`     | Traces + metrics (OTLP/HTTP)|
| `connectrpc.com/otelconnect`   | RPC spans + `rpc.server.*`  |
