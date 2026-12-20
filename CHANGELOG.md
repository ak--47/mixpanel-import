# Changelog

## 3.8.0

Security release. Library API and Node engine (`>=20.20.0`) are unchanged.

### Security

- **stream-json 1.x → 3.9.0.** Fixes GHSA-mjw6-4jj6-33hc (Assembler prototype pollution),
  GHSA-hqr4-qq8f-hg3x (JSONC rescan DoS) and GHSA-528h-pc64-c93x (filter DoS). stream-json 3 is
  ESM-only. `components/json-array.js` loads it on first use of a JSON-array input (Node
  `require(esm)`), so `require('mixpanel-import')` still loads no ESM. The JSONL parser no longer
  uses stream-json at all.
- **Web UI: cross-origin requests refused.** A page on another origin could POST to `/job` or open
  the WebSocket and send `transformCode`, which the server evals. Non-GET requests and WebSocket
  handshakes that a browser sends from another origin now get 403.
- **Web UI: job-id path traversal.** `GET /download/:jobId`, `DELETE /job/:jobId` and the expired-job
  sweep joined the client's `jobId` into a temp path. `..%2F` could read a file outside the temp
  dir and then delete that directory recursively. Job ids must now match `job-<ms>-<base36>` or
  `export-<ms>-<base36>`.
- **Web UI listens on `127.0.0.1` by default.** It bound every interface. Set `HOST` to change it.
  `NODE_ENV=production` or Cloud Run (`K_SERVICE`) still bind `0.0.0.0`.
  **Behaviour change** for anyone who opened a local UI from another machine.
- **Secrets kept out of logs.** `/snowcat/request` logged the request body with `mp_secret`,
  `mp_pass` and `mp_token`; `/job` logged its options. Both are redacted. `JobConfig` auth errors
  printed the whole job (secret, pass, token, S3 secret) to stderr; they now print credential
  field names only.
- **Web UI: uploaded GCS key deleted.** The legacy `/job` route left the uploaded service-account
  key in the temp dir after the job.
- **Web UI: Snowcat `jobType` must be a plain path segment.**
- Dependency fixes: `undici` ^7.30.5, `ws` ^8.23.4, `multer` ^2.5.0, `express` ^5.3.0; lockfile
  updates for `@grpc/grpc-js`, `protobufjs`, `fast-xml-parser`, `qs`, `proxy-addr`,
  `body-parser`. `npm audit --omit=dev` reports 0 vulnerabilities.

### Changed

- `components/parsers.js` exports `jsonArrayParser` in place of `StreamArray` (internal module).
- Removed the unused `ak-fetch` dependency (it pulled a second `undici`, 6.x, into every install).
- Dev: Jest 29 → 30 (needed to load ESM deps); removed the unused `make-mp-data` dev dependency.

## 3.7.5

Security cleanup. No library behavior changed.

### Removed

- **Hardcoded credentials in the web UI.** The "dev values" button in `ui/public/export.js`
  filled a service account name and secret. The button in `ui/public/import.js` filled a project
  token. Both shipped in the npm package. Both values are removed. The service account secret was
  already revoked.
  Enter credentials by hand.
- `plans/` is no longer tracked in git. It stays local only.

## 3.7.4

Counts and record shape changed. No data sent to Mixpanel changed.

### Fixed

- **Event and SCD batches that `/import` rejects whole now count as `failed`.** A 401 (bad or
  wrong-region token), a 5xx or network error after the retries run out, or a body that is not
  JSON used to add 0 to `success` and 0 to `failed`. Each response now accounts for its whole
  batch: `failed += failed_records + (batch - num_records_imported - failed_records)`. A
  non-strict 200 that imports fewer records than it was sent counts the gap the same way. For
  every event/SCD import, `success + failed` equals the records sent in batches. The cause goes
  into `errors`. **Callers that read `failed === 0` as "all good" now see real failures.** Both
  transports share one helper.
- **`destinationOnly` needs no credential.** An event job with `destinationOnly: true` threw
  `No valid authentication method found`. A `destination` is still required.
- **`destinationOnly` counts each written record as `success`.** It reported `success: 0`.
- **Every CSV reader passes rows through flat.** Local in-memory, `gs://` and `s3://` CSV readers
  nested each row into `{event, properties}` and parsed `time` with dayjs, which turned an epoch
  string such as `"1682697615"` into `-8903034000000` (the year 1687). The local streamed reader
  (the default for local files) left rows flat. All four readers now leave rows flat. `fixData`
  shapes them. **Behaviour change for `gs://`, `s3://` and in-memory CSV:** a `transformFunc`
  now gets the flat row, and an event CSV needs `fixData: true` (or a transform) to become a
  valid event.
- `fixData` and `fixTime` turn an epoch `time` string into a number. They left it a string.

## 3.7.3

### Changed

- **Behaviour change: `filterMixpanelNoise` drops Session Replay checkpoints.** Event jobs drop
  every `$mp_session_record` event. Each one points at a recording that exists only in the source
  project, so the destination's replay list showed sessions that cannot play. The match is exact,
  runs on the raw record before any vendor transform or `transformFunc`, and needs no second read
  of the input. It does not run when `vendor` is set or under `fastMode`.
- **The drop list grows by 1:** `$mp_replay_id`, deleted from every event the filter keeps.
- **New count:** `noise_removed` gains `event:$mp_session_record`. Each drop also counts in
  `empty`.
- `components/mixpanel-noise.json` is list version 3, with a new `drop_events` section.

## 3.7.2

### Changed

- **Behaviour change: `filterMixpanelNoise` applies the source project's deletes.** Event jobs
  now drop every `$delete` event, every event that a valid `$delete` deletes, and every event
  with `$is_deleted: true`. They delete the delete-mechanism keys (`$is_deleted`,
  `$delete_event_name`, `$delete_insert_id`, `$delete_inserted_before`, `$inserted_at`,
  `$distinct_id_before_identity`) from the events they keep. The match uses Mixpanel's
  query-time rule and runs on the raw record, before any vendor transform or `transformFunc`.
  The `$delete` index covers one run.
- **The input is read twice.** To find the `$delete` events, the importer reads a file path,
  folder, `gs://` or `s3://` URI, array of those, array of objects, or string of data once
  before the import. This first pass changes no count and ignores `maxRecords`. For cloud
  inputs it doubles the download.
- **Deletes are not applied for three inputs:** a stream you pass in, `export-import-event`
  (a live `/export` call cannot be read twice), and jobs with `vendor` set (this flow is for
  events that came from Mixpanel). For these, the `$delete` events and the delete-mechanism keys
  are kept and counted in `noise_seen`, so the `$delete` events work in the destination.
- **The drop list grows by 8:** `$is_reshuffled`, `$original_distinct_id`,
  `$identity_failure_reason`, `$had_persisted_distinct_id`, `$version`, `$possible_duplicate`,
  `$sampling_factor`, `$bucket`. The `watch` list is now empty. `components/mixpanel-noise.json`
  is list version 2, with a new `delete_keys` section.
- **New counts.** `noise_removed` gains `event:$delete`, `event:deleted` and
  `event:$is_deleted`. `noise_seen` gains `event:$delete:no_target` for a valid `$delete` that
  deleted nothing in the run. Each drop also counts in `empty`, so `total - empty` is the number
  of records sent.
- **Web UI:** the Processing section has a "Filter Mixpanel Noise" checkbox (on by default, event
  imports only). The raw side of a preview no longer runs the filter.

## 3.7.1

### Changed

- **Behaviour change: `filterMixpanelNoise` deletes fourteen more keys.** Mixpanel stamps these on
  ingestion, and they arrive mostly from a Mixpanel export: `$mp_api_endpoint`,
  `$mp_api_timestamp_ms`, `$mp_event_size`, `mp_processing_time_ms`, `$import`, `$mp_actor_type`,
  `$mp_raw_user_agent`, `mp_original_distinct_id`, `mp_original_event_name`, `$warehouse_import_id`,
  `$warehouse_import_job_id`, `$warehouse_import_run_id`, `$warehouse_table`, `$warehouse_type`.
  Event jobs that sent these keys no longer send them. They now count in `noise_removed`, not
  `noise_seen`. The rule widens: a key is deleted when it hides an event in the destination, or
  when it is source-project ingestion metadata. `filterMixpanelNoise: false` still keeps every key.

## 3.7.0

### Changed

- **New default: `filterMixpanelNoise: true`.** For `recordType: 'event'` and
  `'export-import-event'`, the importer now deletes `$preshuffle_distinct_id` from each event's
  top-level `properties`, as the last transform step. Mixpanel's raw export writes this key. In
  any project but the source, the query engine hides every event that carries it, while `/import`
  still counts the event as imported. On one staging import, 5,902,970 events (1.8% of a week)
  were hidden this way. Set `filterMixpanelNoise: false` to keep the keys. Other record types and `fastMode`
  are not changed; an explicit `true` with either is an error.
- **Two new summary maps.** `noise_removed` counts the records each deleted key was removed from.
  `noise_seen` counts the records each watched key was present on (for example `$is_deleted`,
  `$is_reshuffled`), and a watched event name as `event:<name>`. Watched keys are never changed.
  The list is `components/mixpanel-noise.json`, now included in the package.

## 3.6.3

### Fixed

- **Event export accepted a stream the server cut short.** Mixpanel's `/export` server can end a
  `200` response cleanly with the last record cut off and the bare text `terminated early`
  appended. `exportEvents` wrote the body, counted the broken line (or, on the cloud and
  transform paths, skipped it as unparsable) and finalized the file: most of the day was missing
  and nothing failed. Found on a snowcat export where four days kept 5–13% of their records. A new
  tail guard in the export pipeline passes every byte through and fails the attempt with
  `code: 'EXPORT_TERMINATED_EARLY'` when the last line is not valid JSON.

### Changed

- **A failed event export now throws and leaves no output.** Any non-429 failure (the stream
  above, a body that breaks mid-download, an HTTP error) used to log a warning in verbose mode
  and fall through to the commit, which finalized the partial file — or an empty one — as a
  success. Now the cloud upload is aborted (no object is created), a local file is removed, and
  the error is thrown. Callers that relied on a partial result must catch it. 429 handling is
  unchanged.

## 3.6.2

### Fixed

- **Profile and group imports report the wrong `success` count under concurrency.** `/engage`
  answers `{status: 1}` with no per-record count, so for `recordType: 'user'` and `'group'` the
  importer fell back to `job.success += job.lastBatchLength`. That is one scalar on the `JobConfig`,
  overwritten by `addBatchLength()` at every batch **dispatch**. With the default `workers: 50`
  every batch is in flight before any response lands, so each response credited whichever batch was
  queued last. The reported total collapsed to
  `ceil(records / 2000) * (records % 2000 || 2000)` — a 4,415-profile import with `failed: 0` and
  every response `200` reported `success: 1245`. It only reconciled when there was a single batch,
  or when every batch was exactly full. Each response now credits the batch it actually describes.
  Fixed in both transports (`undici` and `got`); event and SCD counting is unchanged, since those
  read `num_records_imported` off the response. Counts only — no records were ever lost or
  double-sent, and `total` was always right.

## 3.6.1

### Added

- **Web UI: `identityReplay` is configurable from both tools.** The import page (E.T.L) and the
  export page (L.T.E, for `export-import-event` migrations) each gain an identity-replay section:
  the core options up front, the rest behind an "Advanced" accordion. The required `isUserId`
  predicate can be authored two ways — a regex string with a **live tester** (paste sample
  distinct_ids, one per line, and see which match) or a **function editor** for predicates a regex
  can't express. Function mode is compiled server-side via the same mechanism as `transformCode`;
  regex mode travels as a plain string and is compiled by the library. The live CLI-command
  preview renders the `--ir-*` flags, with a note when the configuration includes module-only
  options the CLI cannot express. `associationProps` remains module-API-only.

### Fixed

- **Web UI: `/export` and `/export-dry-run` no longer drop `secondRegion`.** The export routes
  build their options object field-by-field, and `secondRegion` was collected by the client and
  logged by the server but never actually set on the options — so export-import jobs targeting a
  different destination region silently used the source region. It is now threaded through, along
  with the new `identityReplay` object.
- **Web UI: `identityReplay` telemetry survives `job-complete`.** The response filter's allowlist
  did not include the `identityReplay` results block, so replay telemetry was stripped from every
  completion payload and from `GET /job/:jobId/status`. It is now included.
- **Web UI: `/dry-run`'s raw pass no longer runs the replay.** The "raw" preview pass nulls out
  transforms but kept `identityReplay`, so the identity graph ran twice and the before/after diff
  showed replayed data on both sides. The raw pass now clears it alongside `transformFunc`.

## 3.6.0

### Added

- **`identityReplay` — migrate events from original ID merge to simplified ID merge.** Projects on
  simplified ID merge hard-reject the identity verbs (`$identify`, `$create_alias`, `$merge`) that
  original projects use to link identities: `/import` returns a 400 and fails the whole batch.
  The new `identityReplay` option group translates an original-merge event stream in-pipeline:

  - Builds an **identity graph** (union-find with transitive closure) from every evidence source
    in the stream — verb events, dual-ID rows, and `$distinct_id_before_identity`.
  - **Rewrites identity verbs** into dual-ID association events (`$user_id` + `$device_id`, default
    event name `identity association`, deterministic per-pair `$insert_id` so re-runs self-dedupe).
    The raw verbs never reach the API.
  - **Classifies bare `distinct_id`s** on ordinary events via a required `isUserId` predicate
    (function or RegExp in module mode, `--ir-user-id-regex` on the CLI): user IDs become
    `$user_id`, everything else becomes a `$device:`-prefixed `$device_id`. This also prevents
    anonymous UUIDs from being promoted to phantom users.
  - **Flushes closure events at end of stream:** every anonymous ID in a resolved cluster gets a
    direct association to the cluster's user, even when the source data only linked it through a
    chain of other anonymous IDs.
  - **Resolves device conflicts pipeline-side, pre-send.** Simplified projects are
    first-write-wins on device→user binding, so clusters with 2+ users go through `onAmbiguous`
    (`'drop'` default, `'resolve'` by evidence rank → recency → lexicographic min, or `'error'`)
    instead of letting API arrival order pick a winner.

  Options (all under `identityReplay: {}`): `isUserId` (required), `graph`, `maxGraphSize`,
  `onGraphOverflow`, `identityEvents` (`'rewrite'` | `'drop'`), `associationEventName`,
  `associationTimestamp` (`'original'` | `'floor'` | pinned epoch number for multi-run
  dedupe), `associationProps`, `bareDistinctId`, `userIdFallbackProps`, `denylist` (test
  accounts — drops whole records), `scrubJunkIds` (neutralizes ingestion's badIDs list
  case-insensitively; the record survives), `onAmbiguous`, `electionScope` (`'cluster'` |
  `'device'` — per-device election follows each device's own direct evidence in multi-user
  clusters), `scrubExportProps`, `minAssociationRate` (fail-closed coverage floor), and
  `graphPath` (write the resolved pair table + unresolved clusters to a local or
  `gs://`/`s3://` path). Results gain an `identityReplay` telemetry block: verbs seen,
  associations emitted (live vs. closure), bare-ID classification counts, junk
  neutralizations, cluster census, ambiguity counts, and the association rate.

  New files: `components/identity-graph.js`, `components/identity-replay.js`. The stage sits
  between the vendor transform and the user transform in `corePipeline`.

  Constraints: events only (`recordType: 'event'` or `export-import-event`); incompatible with
  `fastMode` (throws); if `v2_compat` is also set, `identityReplay` wins and `v2_compat` is
  disabled with a warning. For a dry run, combine with `destinationOnly` — the full replay runs
  (graph, closure, telemetry, `graphPath` artifact) and nothing is sent to Mixpanel.

- **CLI flags:** `--identity-replay` (accepts a JSON blob for the full option group) and
  `--ir-user-id-regex '<re>'` as a convenience for the required predicate. Function-valued
  options remain module-only.

## 3.5.2

### Fixed

- **CLI: `--data-group-id` no longer corrupts large IDs.** The flag was declared `type: 'number'`,
  so yargs coerced the value through a JavaScript double. Mixpanel data group IDs are 19-digit
  integers — above `Number.MAX_SAFE_INTEGER` — so any real-world ID lost precision (e.g.
  `3928097563762691601` became `3928097563762691600`) and group profile exports silently queried a
  nonexistent group. The flag is now `type: 'string'`, which `JobConfig` already handled. Library
  callers passing `dataGroupId` as a string were never affected; pass a string there too.
- **`export-import-group` is now actually wired up.** The record type has been declared in
  `index.d.ts` since round-trip types were added, but `parsers.js` had no branch for it — using the
  literal string fell through the type dispatch and crashed. It now behaves as
  `export-import-profile` in group mode: exports group profiles from `/api/2.0/engage` (pass
  `dataGroupId`) and imports them into the destination project as `group` records (pass `groupKey`,
  and `secondToken` when the destination is a different project). Previously the only way to
  round-trip groups was `export-import-profile` + `dataGroupId`, which still works.

## 3.5.1

### Removed — please read before upgrading

- **The library no longer registers process-global handlers.** Requiring `mixpanel-import` used to
  install five listeners as an import side effect (`components/importers.js`): `unhandledRejection`,
  `uncaughtException`, `exit`, `SIGINT`, and `SIGTERM`. All five are gone. A library has no business
  setting process-level policy for the application embedding it.

  **What changes for you, in order of how much it matters:**

  1. **Your process will crash on uncaught exceptions and unhandled rejections again.** This is the
     intended fix, and it is the one that can surprise you. The old `uncaughtException` /
     `unhandledRejection` listeners logged to `console.error` and *continued*, which suppressed
     Node's default crash. Any consumer that has been silently coasting through errors since adding
     this dependency will start seeing those errors terminate the process. **Those errors were
     always happening — only the reporting changes.** If you want the old behavior, register your
     own handlers; that is now a decision you get to make.
  2. **Graceful shutdown works for consumers now.** Node runs signal listeners synchronously in
     registration order, and the old `SIGTERM`/`SIGINT` handlers called `process.exit(0)` on their
     last line. Because they were registered during the import chain, they nearly always ran first,
     so an application's own shutdown handler never got a turn — including asynchronous drains
     scheduled via `process.prependListener`. Servers with WebSocket or connection draining (notably
     on Cloud Run, which sends `SIGTERM` then `SIGKILL`s 10s later) can now shut down cleanly.
  3. **CLI exit status on Ctrl-C is now `130` instead of `0`.** A supervisor can once again tell
     "asked to stop" apart from "completed successfully."

  The removed hooks accomplished nothing they appeared to. `Pool.close()` is asynchronous and
  `process.exit()` ran synchronously on the very next line, so no pool ever finished closing; the
  `exit` hook was strictly worse, since no async work of any kind can run during the `exit` event.
  Normal CLI completion was already handled by an explicit `process.exit(0)` in `index.js`.

  Reported by the dm4 team, 2026-07-30, after a graceful WebSocket drain silently failed for months.

### Added

- **`mp.destroy()` — lifecycle API for long-lived processes.** Releases the shared undici HTTP
  connection pools. Not required for CLI use or short-lived scripts; useful for servers and workers
  that run occasional imports and want to free sockets between jobs. Safe to call repeatedly, and
  safe to call before further imports — pools are re-created on demand.

  ```js
  const mp = require('mixpanel-import');
  await mp(creds, data, opts);
  await mp.destroy();
  ```

- **CLI-only signal handling.** `SIGINT`/`SIGTERM` during a CLI import now print
  `received <SIGNAL>; aborting import...` and exit `130`. This lives inside the `require.main ===
  module` branch and is deliberately *not* installed for `--ui`, so `ui/server.js` can own its own
  shutdown.

- **Regression guards.** `tests/handlers.test.js` asserts (in child processes) that requiring the
  library adds zero global listeners, that crash semantics are intact, and that a consumer's own
  signal and `uncaughtException` handlers run — including an asynchronous drain. A static scan
  fails the suite if any file under `components/` or `vendor/` reintroduces a `process.on`.
  `tests/pools.test.js` covers the pool lifecycle and retry counts against local HTTP servers; new
  `job config` cases in `tests/unit.test.js` cover the option and endpoint fixes below.

### Fixed

These are long-standing bugs, unrelated to the handler removal above, found while working on it.

- **`maxRetries: 0` no longer silently becomes 10 (or 5).** The option was read with `||`, so an
  explicit `0` — the natural way to say "do not retry" — was falsy and replaced by the default. A
  batch you asked to fail fast would instead retry ten times with exponential backoff. Fixed at all
  six read sites (`job.js`, `importers.js` ×2, `exporters.js` ×3) by using `??`.
- **`compressionLevel: 0` no longer silently becomes 6.** Same `||` bug. Level `0` is a valid gzip
  setting (store, no compression) and was impossible to select.
- **India-region SCD imports no longer go to the EU host.** `endpoints.in.scd` pointed at
  `https://api-eu.mixpanel.com/import` while every other `in` endpoint used `api-in` — a
  copy-paste slip that sent India-region SCD batches to the wrong region. **If you run SCD imports
  with `region: 'IN'`, this changes where your data lands** (correctly, to `api-in`).

### Changed

- **Undici pools are created lazily, keyed by origin.** Previously three `Pool` objects were
  allocated at import time and never closed. They are now created on first use and reachable via
  `destroy()`.
- **Pool origin is derived from the request URL** (`new URL(url).origin`) rather than
  pattern-matching `api-eu` / `api-in` with a hardcoded US default. **No behavior change** — only
  ingest urls reach this code path, so it resolves to the same three origins as before. This is a
  simplification, not a bug fix: the undici transport is never used for exports (`corePipeline`
  routes those to `exporters.js`, which uses `got`), and the export endpoints on
  `data.mixpanel.com` / `mixpanel.com` were always correct.
- **Undici socket failures are reported through a pool-scoped `connectionError` listener** instead
  of a process-global handler.

### Notes

- Consumers who deliberately relied on the suppressed-crash behavior should register their own
  `uncaughtException` handler. Note that continuing after an uncaught exception leaves the process
  in an undefined state; Node's default is to crash for good reason.
- Graceful WebSocket shutdown in `ui/server.js` is unblocked by this release but not yet
  implemented — tracked as follow-up work.

## 3.5.0

### Added
- **GCS network resilience for cloud reads.** New `resumeOnStall` option (default `false`): when a
  mid-stream stall kills a GCS read, the source is reopened at the last-received compressed byte
  offset (generation-pinned range read) and streaming continues through the same pipeline. Gzip
  resume sits upstream of gunzip, so the zlib trailer remains the integrity net — any offset
  uncertainty fails loudly instead of guessing. JSONL/NDJSON GCS reads only in this release.
  - `cloudResumeAttempts` (default 3) bounds consecutive no-progress resumes; delivering 10MB after
    a resume resets the budget so large flaky files can complete.
  - `cloudRetryBackoffMs` (default 1000) tunes the exponential backoff.
  - `cloudStreamCallback` receives serializable per-file telemetry events: `stall`,
    `resume-attempt`, `resume-success`, `resume-fail`, `file-skip-missing`, `open-retry`.
  - New result counters: `stallsDetected`, `resumesAttempted`, `resumesSucceeded`,
    `filesSkippedMissing`, `bytesResumed`.

### Changed
- **Multi-file GCS/S3 reads never silently skip files.** Transient creation-time errors are
  retried (3x exponential backoff) and then fail the job with the file path and preserved error
  code. Cleanly missing files (404) are still skipped, but are now counted in
  `filesSkippedMissing` and surfaced via `cloudStreamCallback`.
- **1-element array inputs route through the single-file path.** A missing file in a 1-element
  array now throws (single-file semantics) instead of resolving empty.
- **S3 multi-file reads now respect backpressure.** Multi-file concatenation was rewritten as
  for-await loops with proper drain handling (previously unbounded buffering).
- **Dependency refresh (CJS-safe bumps only).** `@google-cloud/storage` ^7.21.0,
  `@aws-sdk/client-s3` ^3.1095.0, `pino` ^10, `undici` ^7, `ws`, `express` ^5, `multer` ^2, and a
  `uuid` override for a transitive vulnerability. Production audit: 0 vulnerabilities (was
  3 critical / 18 high). `engines.node` is now `>= 20.20.0`.

### Notes
- Resume offsets are stored-object offsets: exact for plain `.gz` objects, but objects uploaded
  with `contentEncoding: gzip` metadata may be transcoded by GCS, which ignores range requests —
  canary against your real objects before relying on resume.
- The GCS client skips checksum validation on ranged reads; for gzip the CRC32/ISIZE trailer
  covers integrity, while plain JSONL resume relies on offset exactness alone.

## 3.4.1

### Fixed
- **Wrapped multi-file cloud read failures now expose the original transport error code.** The
  fatal errors produced by mid-stream read failures in multi-file GCS/S3 imports
  (`Multi-file GCS read failed ...` / `Multi-file S3 read failed ...`) now carry the original
  error's `code` property (e.g. `ECONNRESET`), so callers' retry logic can classify them as
  transient. Message text and failure semantics are unchanged.

## 3.3.2

### Changed
- **`progressCallback` now fires independently of console verbosity.** Previously the import
  `progressCallback` was only invoked as a side effect of the CLI progress printer, so it never
  fired unless `verbose` or `showProgress` was enabled. It now fires whenever provided, regardless
  of `verbose`/`showProgress`, so UI/programmatic consumers get progress updates without stdout spam.
  - Throttled by `LOG_INTERVAL` (default 100ms) — not called per-record.
  - The stdout progress bar remains gated behind `verbose`/`showProgress`.
  - Callback signature is unchanged: `(recordType, processed, requests, eps, bytesProcessed)`.
  - A final `progressCallback` now also fires at pipeline flush so consumers can render a terminal 100% tick.
  - This is consumed by [@ak--47/dungeon-master](https://github.com/ak--47/dungeon-master) for UI import progress.
  - Note: the export/download `progressCallback` (different arg shape) is unaffected.
