# CLAUDE.md

Guidance for Claude Code (claude.ai/code) when working in this repository.

## Important Instructions

- **Tests: run the offline suites freely; `/verify` has the command. Only AK runs `int.optional`, `sanity`, `cloud` and
  `vendor`: they need credentials, live projects or local data.** `npm test` is Jest in **watch mode**
  (it never exits — use `node --experimental-vm-modules node_modules/jest/bin/jest.js <path> --watchAll=false`
for one-shot runs; plain `npx jest` cannot load ESM-only deps such as stream-json 3 and hyparquet). Some suites make
  **live network calls** and can be slow or flaky: `tests/int.optional.test.js` and
  `tests/sanity.test.js` take a long time, and anything hitting the export APIs is subject to
  rate limits (60 req/hr). Old fixture data (>5 years) can also age out of API time bounds.
  Do not get stuck re-running or "fixing" failures in live-network suites that are
  environmental — note them and move on. Fast local suites (`unit`, `handlers`, the per-module
  suites) are safe to run any time.

## Overview

`mixpanel-import` streams data to Mixpanel's ingestion APIs — events, user profiles, group profiles,
lookup tables — and pulls data back out via the export APIs. Usable as a CLI, as a library, and
through a web UI. Node `>=20.20.0`, npm `>=10`.

Deeper references, kept out of this file on purpose:

- [docs/performance.md](docs/performance.md) — memory/throughput model, BufferQueue, cloud resilience, v3.1.0 refactor history
- [docs/web-ui.md](docs/web-ui.md) — UI routes, HTTP endpoints, WebSocket protocol, logging, deploy
- [docs/internal/success-metrics.md](docs/internal/success-metrics.md) — what the web UI measures (kept in a subfolder so npm does not publish it)
- [docs/websocket-hybrid-pattern.md](docs/websocket-hybrid-pattern.md) — why jobs run over the socket on Cloud Run
- [README.md](README.md) — user-facing docs: data sources, gzip, cloud storage, full options reference
- [CHANGELOG.md](CHANGELOG.md) — release history (currently back to 3.3.2)

## Development Commands

| Command | What it does |
|---|---|
| `npm test` | Jest in **watch** mode |
| `npm run coverage` | Jest with coverage, opens the HTML report |
| `npm run lint` | ESLint (`.eslintrc.json`) |
| `npm run lint:oxlint` | oxlint (`oxlint.config.mts`) |
| `npm run typecheck` | `tsc` against `index.d.ts` + JSDoc |
| `npm run validate` | typecheck + lint + memory cap check (`scripts/check-memory-cap.mjs`) |
| `npm run cli:test` | CLI smoke test against `./testData/moarEvents.json`. `testData/` is gitignored, so a fresh clone lacks that file; `npm run generate` writes `./testData/someTestData.json`, not `moarEvents.json` |
| `npm run cli:help` | Print CLI options |
| `npm run generate` | Fake data into `./testData/` via `components/fakeData.js` |
| `npm run benchmark` | Performance suite in `benchmarks/` |
| `npm run prune` | Clear `logs/`, `mixpanel-exports/`, `tmp/`, `benchmarks/results/` |
| `npm start` | Web UI (equivalent to `node index.js --ui`) |
| `npm run ui:dev` | Web UI under nodemon |
| `npm run deploy` | Cloud Build → Cloud Run |
| `npm run dev` | nodemon on `scratch.js` — a gitignored personal scratchpad, not a general dev server |

## Architecture

### Components

| File | Role |
|---|---|
| `index.js` | Entry point, orchestration, CLI branch, exports |
| `components/job.js` | `JobConfig` — credentials, options, defaults, running stats |
| `components/pipelines.js` | `corePipeline` — stream assembly and record-type dispatch |
| `components/parsers.js` | Input detection (file, dir, array, stream, `gs://`, `s3://`) → readable streams |
| `components/transforms.js` | Built-in transforms and validation helpers |
| `components/importers.js` | Ingest HTTP layer (undici pools + legacy `got`), pool lifecycle |
| `components/exporters.js` | Export/annotation/SCD/lookup-table operations (uses `got`) |
| `components/validators.js` | Credential and token validation |
| `components/cli.js` | yargs CLI definition |
| `components/buffer-queue.js` | Memory-aware throttle between cloud sources and the pipeline |
| `components/resilient-source.js` | Idle-watchdog + range-read resume for cloud reads |
| `components/destination-writer.js` | Write/tee output to a destination instead of, or alongside, Mixpanel |
| `components/smart-config.js` | Memory monitor stage and adaptive config |
| `components/identity-graph.js` | Union-find identity graph (no internal imports) for identityReplay |
| `components/identity-replay.js` | Original→Simplified id-merge translation stage (`identityReplay` option) |
| `components/deletes.js` | `DeleteIndex` (no internal imports): applies the source's `$delete` events for `filterMixpanelNoise` |
| `components/mixpanel-noise.json` | The `filterMixpanelNoise` key list; must stay byte-identical with snowcat's Go worker copy |
| `components/constants.js` | Shared constants; no internal `require`s (avoids cycles) |
| `components/jsonl.js`, `logs.js`, `meta.js`, `fakeData.js` | JSONL helpers, logger config, project metadata, test-data generator |
| `components/json-array.js` | Lazy loader for ESM-only stream-json 3 (`StreamArray`); keep it lazy so `require('mixpanel-import')` never loads ESM |
| `vendor/` | Source-platform transforms: amplitude, ga4, heap, june, mixpanel, mparticle, posthog |
| `ui/` | Express + `ws` server and static front-end |

### Data flow

1. `parsers.js` detects the input type and builds a readable stream.
2. `corePipeline` in `pipelines.js` diverts non-streaming record types, then assembles Transform stages.
3. Records are batched by count **and** bytes (`createSmartBatcher`).
4. `importers.js` sends batches concurrently.
5. Responses are aggregated onto the `JobConfig` and returned as `ImportResults`.

### Pipeline stages

Stage list is **branch-dependent**, not fixed. `corePipeline` first short-circuits non-streaming
record types (`table`, `export`, `profile-export`, `annotations`, `get-annotations`,
`delete-annotations`, `profile-delete`) to `exporters.js` / `flushLookupTable`. Remaining types
build a stage array:

- **Prelude** (conditional): `createMemoryMonitor` when `verbose` or `memoryMonitor`.
- **Normal mode:** `createExistenceFilter` → [`createDeleteApplier` when the delete prescan ran] →
  [`createNoiseEventDropper` when `filterMixpanelNoise` is active and no `vendor`: drops `$mp_session_record`] →
  `createVendorTransform` →
  [`createIdentityReplay` when `identityReplay` is set] → `createUserTransform` →
  `createFlattenStream` → `createDedupeTransform` → `createExistenceFilter2` →
  `createHelperTransforms` → `createStringifyCacher`.
  Only one flatten stage exists, after the user transform — vendor transforms are 1:1.
  The identityReplay stage swallows `$identify`/`$create_alias`/`$merge` verbs and emits
  synthetic `identity association` events at flush — a user `transformFunc` downstream must
  tolerate those nested records.
- **Delete prescan:** for `filterMixpanelNoise` event jobs whose input can be read twice (not a
  caller's stream, not `export-import-event`, no `vendor`), `index.js` calls `prescanDeletes`
  (`parsers.js`) before `determineDataType`. It reads the input once through a shadow of the job,
  so it changes no counter, and sets `job.deleteIndex` / `job.noiseDeletesApplied`. Tests that pin
  per-read cloud counts must set `filterMixpanelNoise: false`.
- **`fastMode`:** collapses the above to `createExistenceFilter` → `createStringifyCacher`.
- **Sink:** `createSmartBatcher` → optional `createTeeStream(destinationStream)` →
  `createHttpSender` → `createLogger`. With `destinationOnly`, records bypass batching and the HTTP
  sender entirely and are written one at a time to the destination stream.

`createBatcher` and `createSizeBatcher` still exist but are **deprecated** — `createSmartBatcher`
does count and size batching in one pass. Don't add new call sites.

### Transport

`job.transport` selects the ingest client: **`undici` is the default**, `got` is the legacy path
(`components/job.js` → `this.transport = opts.transport || 'undici'`). `pipelines.js` picks
`flushToMixpanelWithUndici` vs `flushToMixpanel` accordingly. `exporters.js` and
`validators.js` always use `got`. Both flush functions must stay behaviorally equivalent —
`tests/pools.test.js` exercises the undici path against local servers.

### Authentication

Service account (preferred) or legacy API secret:

- Service account: `acct`, `pass`, `project`
- API secret: `secret`
- Extra, by record type: `token` (profiles/groups), `groupKey` (groups), `lookupTableId` (tables)

Which credentials a given record type actually needs is not uniform — export operations in
particular differ from ingest. `tests/int.optional.test.js` is the working reference for real
per-record-type credential combinations.

### Process-Global Handlers: Hard Rule (v3.5.1)

**Library code must never call `process.on` / `process.once` / `process.prependListener`.** No
`uncaughtException`, `unhandledRejection`, `exit`, `SIGINT`, or `SIGTERM` listeners in
`components/`, `vendor/`, or the module scope of `index.js`.

Why this is a rule and not a preference:
- `uncaughtException` / `unhandledRejection` listeners **replace** Node's default crash behavior. A
  library that registers one silently disables crash-on-error for every embedding application.
- Signal listeners run **synchronously in registration order**. A library registered during the
  import chain always wins the race, so a `process.exit()` in its handler means the application's
  own graceful-shutdown handler never runs — `prependListener` does not help, because any realistic
  drain is asynchronous and returns before its work completes.

Through v3.5.0, `components/importers.js` registered all five. They were removed in 3.5.1.

**Where process-level policy belongs instead:**
- CLI-only concerns → inside the `require.main === module` branch in `index.js`, and specifically
  inside the non-`--ui` arm, so `ui/server.js` can own its own shutdown.
- Resource cleanup → the exported `destroy()` lifecycle API (see below).
- Transport-level errors → scoped listeners on the resource that failed (e.g.
  `pool.on('connectionError')`), never process-wide.

**Guard:** `tests/handlers.test.js` enforces this. It asserts in child processes that requiring the
library adds zero global listeners, and statically scans `components/` and `vendor/` for
`process.on(`. If you add a handler, that suite fails — that is intentional, do not weaken it.

### Pool Lifecycle & `destroy()`

Undici pools live in a `Map` keyed by origin in `components/importers.js`, created lazily by
`getPool(url)` on first request. Origin is derived from the request URL via `new URL(url).origin`,
so each host gets a pool pointed at itself.

Only **ingest** urls reach `getPool()` — `api.mixpanel.com`, `api-eu.mixpanel.com`,
`api-in.mixpanel.com`. `corePipeline` diverts `export`, `profile-export`, `profile-delete`,
`annotations`, and `table` record types to `exporters.js` (which uses `got`) before the undici
sender runs, and `export-import-*` reassigns `recordType` to `event`/`user`/`group` in
`parsers.js`. The `data.mixpanel.com` / `mixpanel.com` export hosts never touch the undici pools.

`destroy()` closes all pools and clears the map. It is exported from `components/importers.js` and
re-exported as `mpImport.destroy` in `index.js`. It is idempotent and re-entrant: pools are
re-created on demand, so a consumer may call it after every job. It is optional — the CLI does not
need it, since `index.js` force-exits on completion.

## Configuration

`index.d.ts` is the source of truth for the `Options` type. Frequently touched:

- `recordType` — not just the 4 ingest types; `RecordType` in `index.d.ts` is the full list. Ingest: `event`, `user`, `group`, `table`. Export/ops: `export`,
  `profile-export`, `profile-delete`, `group-export`, `group-delete`, `scd`, `annotations`,
  `get-annotations`, `delete-annotations`. Round-trip: `export-import-event`,
  `export-import-profile`, `export-import-group` (rewritten to `event`/`user`/`group` in `parsers.js`).
- `transport` — `'undici'` (default) | `'got'`
- `workers` — concurrency, **default 50** (alias: `concurrency`)
- `recordsPerBatch` — default 2000, capped at 2000 for events/users and 200 for groups
- `bytesPerBatch` — default 9.8 MB
- `vendor` / `vendorOpts` — source-platform transform
- `transformFunc` — user transform; may return an array, which the flatten stage expands
- `compress` — gzip request bodies (events only)
- `fastMode`, `destination`, `destinationOnly` — pipeline shape switches
- Throttle and resilience options — see [docs/performance.md](docs/performance.md)

## Gotchas

- **`jsonCache` is disabled.** `pipelines.js` sets it to `null` and threads it through only for
  signature compatibility; `bytesCache` (a `WeakMap`) is the live cache. Any comment or doc claiming
  JSON stringification is cached is describing the disabled path.
- **Local `.parquet.gz` is not supported.** Gzip auto-detection covers `.json.gz`, `.jsonl.gz`,
  `.csv.gz`, `.ndjson.gz`, `.txt.gz`, `.tsv.gz`; Parquet gzip works from GCS/S3 only. `isGzip: true`
  forces decompression for files without a `.gz` extension.
- **Multiple input files must share one format and one compression state.**
- **Missing cloud files are skipped, not fatal** — the pipeline continues.
- `components/constants.js` must stay free of internal `require`s; it exists to break a cycle.
- The `--ui` CLI arm installs no signal handlers by design. Don't "fix" that.

## Testing

Jest, config in `jest.config.json`. `npm test` runs in watch mode.

| Suite | Covers |
|---|---|
| `tests/unit.test.js` | Job config, transforms, parsers |
| `tests/handlers.test.js` | Process-global handler guard (child processes + static scan) |
| `tests/pools.test.js` | Undici pool lifecycle and retry counts against local servers |
| `tests/cloud.test.js`, `cloud-failure.test.js` | GCS/S3 paths and failure handling |
| `tests/vendor.test.js` | Vendor transforms |
| `tests/identity-graph.test.js`, `identity-replay.test.js`, `identity-replay-pipeline.test.js` | identityReplay: graph module, stage semantics, full-pipeline integration (all local, no network) |
| `tests/sanity.test.js`, `jsdocTests.js` | Smoke tests and JSDoc examples |
| `tests/int.optional.test.js` | Live-API integration — despite the name it matches `testMatch` and runs with the rest; needs a `.env` (format documented at the top of the file) |

<!-- ak-repo-setup:plans v5 -->
## Plans

Specs and plans for work on this repo go in `plans/`, not in root files or an ad-hoc `docs/` folder. Research and raw material go in
`research/`. One file (`<yyyy-mm-dd>-<desc>.md`) or one folder per effort. Move it whole when its state changes.

- `plans/active/`: work in progress. Parked work stays here, with `Parked <yyyy-mm-dd>: waits for <what>` at the top.
- `plans/completed/`: shipped. First move each open item to `TODO.md`: nobody reads a completed plan for work.
- `plans/abandoned/`: stopped. Add one line at the top: the date and why.
- The folder is the state. The top of a plan says only what comes next. Correct it in the commit that does the work: a
  stale "not started" makes a later session build it again.
- Code names a plan by its name (`2026-01-02-x.md` section 3), never by its path: comments and test titles too. The path changes when
  the plan moves, and that edit to a source file deploys the service.
- `plans/` is local only (gitignored).
<!-- /ak-repo-setup:plans -->

<!-- ak-repo-setup:research v5 -->
## Research

`research/` at the repo root is local only: git ignores it, always. Make the folder when you need it.

- **Put here:** anything sensitive (customer data, quotes, revenue, Slack or call text), raw files and exports, research notes, and scratch work.
- **Keep out of git:** never `git add -f` a file from it, and never copy sensitive text from it into a commit, a PR, `MEMORY.md` or `TODO.md`.
- Research that leads to work on this repo: write the plan in `plans/`, with no sensitive text.
  Nothing tracked may depend on a file in `research/`: another clone does not have it.
<!-- /ak-repo-setup:research -->

<!-- ak-repo-setup:todo v5 -->
## TODO

[TODO.md](TODO.md) holds small tasks for later: each fits in one session and needs no plan. Newest first, one
`## <task> (<priority>; noted <yyyy-mm-dd>)` section each. Remove a task when it ships. A task that needs a spec
becomes a plan in `plans/active/`.
<!-- /ak-repo-setup:todo -->

<!-- ak-repo-setup:memory v5 -->
## Memory

[MEMORY.md](MEMORY.md) says why this repo is the way it is. Git says what changed. Never write the same thing in both.
For what shipped and when, read `git log`, merged PRs and releases, not `MEMORY.md`.

- **Add** a decision and its reason (who made it, what was rejected), or something learned that the code does not show (a
  measured fact, an outside limit, a dead end). Never secrets or customer data.
- **Never add** what shipped, a release, files changed, versions, PR lists or test counts. Most commits and releases need no entry.
- **Read it** before you change behavior a past decision set. Never `@`-import it.
- **A reversed decision**: add a new entry that says what it replaces. Move the old one to the archive.
- **It archives itself** at 5,000 words: move whole entries word for word, oldest first, into
  `memory-archive/YYYY-MM.md`, and never edit them there. Look there for early choices. Run `node scripts/check-memory-cap.mjs`
  before each commit.
<!-- /ak-repo-setup:memory -->

## Memory notes

- This repo is public. Anyone can read `MEMORY.md`, `TODO.md` and `memory-archive/`: no customer names, tokens or internal
  links in them.
- The cap check also runs in `npm run validate`.

<!-- ak-repo-setup:guardrails v5 -->
## Guardrails

- No AI attribution in any commit, tag, PR, issue or release: no Co-Authored-By trailer for an AI tool, no
  "Generated with" footer. `.claude/hooks/block-ai-attribution.sh` blocks it, and `.claude/settings.json` turns
  Claude Code's attribution off.
- oxlint lints each JS or TS file an agent writes (`.claude/hooks/oxlint-on-edit.sh`). Fix what it reports.
  Repo rules and overrides go in `oxlint.config.mts`; ak-repo-setup never rewrites that file.
- The hook files in `.claude/hooks/` come from ak-repo-setup. Do not edit them here. Change them in ak-repo-setup,
  then run its apply in this repo.
<!-- /ak-repo-setup:guardrails -->
