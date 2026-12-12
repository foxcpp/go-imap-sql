# Agent guidance

## Layout and boundaries

- Single Go module `github.com/foxcpp/go-imap-sql` (`go 1.27.4` in `go.mod`); root package `imapsql` is the SQL-backed IMAP storage backend. README's "Go 1.13 required" is historical.
- `cmd/imapd` is a dumb, unauthenticated IMAP server: `imapd <endpoint> <driver> <dsn> <fsstore>`. It hardcodes pprof on `127.0.0.2:9999` and enables SORT/THREAD. `cmd/imapsql-ctl` is the low-level DB administration CLI.
- Storage paths: `backend.go` (construction/`New`/`Login`), `mailbox.go`, `user.go`, `delivery.go`, `fetch.go`; SQL lives in `sql*.go`; dialect workarounds in `dbhacks.go`; schema versioning/upgrades in `schema.go`.
- `New(driver, dsn, extStore, opts)` is the only entrypoint. Constructing two `Backend`s for one database is documented as unsafe: each keeps state (prepared-statement caches, the in-process update manager) that must stay synchronized and nothing enforces it.
- The backend performs no authentication: `Backend.Login` ignores the password and creates the account if missing (`GetOrCreateUser`). Wrapping servers must authenticate. `defaultPassHashAlgo` in `backend.go` is referenced nowhere in Go code (legacy CI sets it via `-ldflags -X`); it is not part of login.
- `go.mod` pins a fork via `replace github.com/emersion/go-imap => github.com/foxcpp/go-imap`. Keep the v1 API and the `emersion/go-imap` import path; `go-imap-v2` exists only as an unmerged branch.

## Tests and verification

- Default suite: `go test ./...` (~2 s, SQLite only, no external services). Root package tests are CGo SQLite via `mattn/go-sqlite3`.
- There is no live CI config: `.travis.yml` is legacy (pins Go 1.11.4) and there is no `.github/workflows`. Do not trust it as a verification recipe; its `-count=8 -race` shape is still a reasonable stress run locally.
- Single test: `go test . -run '^TestDeliveryReuseAfterAbortAndCommit$' -count=1`.
- Test flags come from `TestMain` in `utils_test.go`: `-test.driver`/`TEST_DB`, `-test.dsn`/`TEST_DSN`, `-test.fsstore`/`TEST_FS_STORE`, `-test.preserve-db`/`PRESERVE_DB=1`. Default driver is `sqlite3`; absent `TEST_DSN` the DSN is a file at `t.TempDir()/imapsql.db`. `-test.preserve-db` instead puts DB and message store in a shared temp dir so failing state can be inspected.
- PostgreSQL coverage is opt-in: `go test -tags testcontainers . -run TestWithPostgres` starts a `postgres:16-alpine` testcontainer and snapshots it. Requires Docker; it ignores `TEST_DB`/`TEST_DSN` (see TODO in `postgresql_test.go`).
- Most behavioral coverage is not local test code: `TestWithFSStore`, `TestWithLZ4`, `TestWithPostgres` delegate to `github.com/foxcpp/go-imap-backend-tests`. Deviations from that suite are blacklisted in `utils_test.go` `TestMain` (currently RFC 7889: `STATUS APPENDLIMIT` reports the mailbox-only limit).
- InterIMAP conformance is a real test, gated three ways: `//go:build imaptest`, a `-test.imaptest-dir` pointing at a scripted tests directory, and an `imaptest` binary on `PATH` or via `-test.imaptest`. Without the dir `TestImaptestScripted` skips, so `go test ./...` silently passes it. Flags: `-test.imaptest`, `-test.imaptest-dir`, `-test.imaptest-rawlog`. Run `FailOnStateError: false` (see XXX in `imaptest_test.go`) so state errors do not fail the suite yet.
- `imaptest.md` is a checked-in snapshot of past InterIMAP results (envelope group syntax, addresses with comments, SIZE accounting) — reference material describing known gaps, not a current pass/fail record.
- `go build ./...` and `go vet ./...` are clean; use them as the cheap gate. `gofmt -l .` reports 4 files (`errors_noncgo.go`, `cmd/imapsql-ctl/{sqlite3,termios,termios_stub}.go`) because they carry only legacy `// +build` lines. Do not "fix" them without deciding to migrate the build constraints.
- `golangci-lint run ./...` fails before linting: `.golangci.yml` is a pre-v2 config (no `version:` key) and installed golangci-lint 2.x exits 3 with `unsupported version of the configuration`. Use `golangci-lint run --no-config ./...` if a lint pass is needed; current master already has ~85 findings (48 errcheck, 25 staticcheck, 11 unused), so treat it as a baseline, not a clean gate.
- Protocol-visible changes (FETCH/BODYSTRUCTURE/SEARCH semantics) must be checked against the RFC; ask for the reference if the extension is unclear.

## Database and build-tag gotchas

- Driver strings are not interchangeable. `sqlite3` = CGo `mattn/go-sqlite3`; `sqlite` = modernc, whose DSN syntax differs and is rewritten by `addModerncSqliteParams`. `modernc.org/sqlite` is not a dependency of this module — a program asking for the `sqlite` driver must import it, or `New` fails at `sql.Open`.
- `New` rewrites SQLite DSNs (WAL, `busy_timeout`, `foreign_keys`, `_txlock=immediate` for modernc), so hand-built pragmas/DSNs in tests can silently conflict with `Opts`.
- Passing `:memory:` to `New` does not give you a shared in-memory DB. The DSN is rewritten to `file::memory:?...`, so the `b.db.dsn == ":memory:"` guard in `configureEngine` (`sql.go`) never matches and the pool is not capped; each additional physical connection then sees `no such table: users`. Verified with a 4-connection probe: 1/4 had the schema. Use a file DSN or `file:name?mode=memory&cache=shared` instead.
- Build tags: default build includes `errors.go` (`cgo && !nosqlite3`); `-tags nosqlite3` or `CGO_ENABLED=0` selects `errors_noncgo.go`, which drops SQLite busy/locked serialization-error classification while keeping PostgreSQL. Both variants compile — verify a change under at least one non-CGo build if it touches error handling.
- `sqlite_secure_delete` is a `mattn/go-sqlite3` build tag (see README), not a tag in this repo.
- Do not assume dialect-agnostic SQL: `dbhacks.go` branches on `sqlite3`/`sqlite` for transactions and retry behavior. PostgreSQL tests are the only check that a new statement works outside SQLite.
- `SchemaVersion` (`backend.go`) must be bumped with a matching `upgradeSchema` step in `schema.go`; `New` refuses databases newer than the constant and ones too old to upgrade (currently only 5→6 is migrated).

## Things that look safe but are not

- `bodystructure_easyjson.go` and `cached_header_easyjson.go` are easyjson output patched by hand (the types live in another package). There is no `go:generate` directive; regenerating them breaks the build or the patch.
- `imapsql-ctl` writes straight to the database. It cannot send IMAP notifications, so writing to mailboxes of connected clients can corrupt client state — same caveat the CLI documents under `--unsafe`.
- `Opts` is readable and writable after construction, but only some fields: `PRNG` and `CompressAlgoParams` must not change while serving; `CompressAlgo`, `ExclusiveLock`, `CacheSize`, `NoWAL` are ignored after `New`.
- Compression algorithm names are a registry (`compress.go`: `""`, `lz4`, `zstd`); an unknown `Opts.CompressAlgo` makes `New` fail, and plugin algorithms must be registered via `RegisterCompressionAlgo` before `New`.
