# Findings: destination-only mode and CSV `time` parsing

**Found:** 2026-09-25, while building snowcat's transform-only job type (`POST /transform`).
**Source repo:** `~/code/snowcat`, PR #27.
**Found in:** mixpanel-import 3.4.1. I re-checked findings 1, 2 and 4 on 3.6.2, and they still happen there.
**Status:** Fixed in 3.7.4 (findings 1–3). CSV went "flat everywhere": no reader shapes rows; fixData does. Finding 4 (double count) not changed.

## Context

Snowcat's transform job uses `destination: "gs://…"` + `destinationOnly: true`. Each record is
parsed and transformed, then written to GCS, and nothing is sent to Mixpanel. The Go port
(`~/code/mixpanel-go-worker`) copies the same behavior on purpose. It has the same issues
wherever it says "parity" with this repo.

---

## 1. CSV `time` given as an epoch string becomes a large negative number (GCS and small local files only)

**Symptom.** A CSV row with `time` = `1682697615` (epoch seconds, read as a string) arrives as
`"time": -8903034000000`. That value is the year 1687.

**Root cause.** `dayjs.utc(time).valueOf()` gets a **string**. dayjs reads a numeric string as a
date pattern, not as an epoch. Checked with the dayjs version that 3.6.2 installs:

| input | `dayjs.utc(input).valueOf()` |
|---|---|
| `"1682697615"` (string, seconds) | `-8903034000000` (1687-11-15) |
| `"1682697615000"` (string, ms) | `-8903034000000` (1687-11-15) |
| `1682697615` (number, seconds) | `1682697615` (1970-01-20; seconds taken as ms) |
| `1682697615000` (number, ms) | `1682697615000` (correct) |
| `"2023-04-28T16:00:15Z"` | `1682697615000` (correct) |

CSV cells are always strings, so every CSV with an epoch `time` column hits row 1 or row 2.

**The three CSV readers do not agree.** This makes the bug depend on where the file is:

| reader | where | shapes the row into `{event, properties}`? | `time` |
|---|---|---|---|
| `csvStreamer` | `components/parsers.js:1058-1106` (local, streamed) | **no.** The shaping code is commented out and the row passes through flat | the string, unchanged |
| `csvMemory` | `components/parsers.js:1114+` (local, in memory) | yes | `dayjs.utc(time).valueOf()`: wrong for epoch strings |
| `createGCSCSVStream` | `components/parsers.js:1556+`, transformer at ~1660 (GCS) | yes. Its comment says "same as local csvStreamer", which is wrong | `dayjs.utc(time).valueOf()`: wrong for epoch strings |

**Reproduction.** I ran this with 3.6.2, the same file both ways. `sample.csv` has the header
`event,distinct_id,time,colorTheme` and rows such as `button_click,7e1d…,1682697615,red`.

```js
await mp({ token: "abc" }, "/tmp/sample.csv",
  { recordType: "event", streamFormat: "csv", destination: "/tmp/out.ndjson", destinationOnly: true });
// {"event":"button_click","distinct_id":"7e1d…","time":"1682697615","colorTheme":"red"}   <- flat, untouched

await mp({ token: "abc" }, "gs://snowcat/transform-tests/inputs/csv/2026/09/sample.csv", { …same });
// {"event":"button_click","properties":{"distinct_id":"7e1d…","time":-8903034000000,"colorTheme":"red"}}
```

A plain import sends the same records, so this affects every CSV import, not only
destination-only mode. The Go port follows `csvStreamer` (`internal/parse/csv.go:25` cites
`parsers.js:1058-1106`). I ran the Go CLI on the local file, and it also leaves rows flat. I did not
check Go against a GCS CSV.

**Suggested fix.**
- Pull the row shaping into one function that all three readers call. They should agree.
- In that function, read a numeric `time` string as an epoch before calling dayjs:
  - digits only, ≤ 10 → seconds × 1000
  - 13 digits → ms
  - otherwise use `dayjs.utc`
- The time fixers used by `fixData` / `fixTime` may already have this rule. Reuse it if so.
- Decide whether local streamed CSVs should be shaped at all. Today they are not, and a flat row
  is not a valid Mixpanel event. Either way, the GCS and local paths must match.
- Add tests: numeric `time` strings (seconds and ms) and ISO strings, for all three readers.

---

## 2. `destinationOnly` still requires a credential for events

**Symptom.** In destination-only mode nothing is sent, so a credential is meaningless. But an
event job with no credential throws:

```js
await mp({ project: "", token: "", secret: "" }, "/tmp/smol.ndjson",
  { recordType: "event", destination: "/tmp/out.ndjson", destinationOnly: true });
// Error: No valid authentication method found      (user and group: OK)
```

**Root cause.**
- `resolveProjInfo()` (`components/job.js:923-983`) lets only `dryRun || writeToFile || fixData`
  skip auth, at ~line 969. `destinationOnly` is not on that list.
- The constructor has the same list for `allowEmptyCredentials` at `components/job.js:99`.
- **Order bug:** `resolveProjInfo()` runs at `job.js:320`. `this.writeToFile` is assigned at
  `:330` and `this.destinationOnly` at `:358`. Both run after the auth check, so adding
  `destinationOnly` to the list at :969 is not enough on its own.
- The Go port already records the `writeToFile` half of this in `internal/job/auth.go:58-62`, as a
  deliberate deviation.

**Why snowcat cares.** AK decided that a transform job must NOT require `mp_token`. Requiring it
gives the wrong impression that data goes to Mixpanel. Snowcat cannot make the token optional
for event transforms until this fix is released. The Go worker needs the same change in
`auth.go`, and its request validation in `cmd/worker/importjob.go:74` needs it too.

**Suggested fix.**
- Add `destinationOnly` to both lists: `job.js:99` and the escape at `:969`.
- Assign `dryRun`, `writeToFile`, `destinationOnly` and `fixData` **before** calling
  `resolveProjInfo()`.
- Keep `destinationOnly` without a `destination` as an error. It already is one, in `pipelines.js:636` / `:699`.
- Test: an event, destination-only, with empty creds, writes the file and does not throw.

---

## 3. `destinationOnly` never counts a written record

**Symptom.** Every destination-only run reports `success: 0`, however many records it wrote.

**Root cause.**
- The destination-only transform (`components/pipelines.js:~705-730`) passes
  `[{success: 1, failed: 0}, [record]]` to `createLogger`.
- `createLogger` never adds that `success` into `job.success`.
- The Go port copies this on purpose (`internal/pipeline/pipeline.go`, in the comment "note JS
  never folds that 1 into job.success").

**What snowcat does today.** Snowcat derives the count as `total - empty - outOfBounds - failed`.
Output line counts confirm this rule on 3.4.1 and 3.6.2, and live on 129,461 records. It works
because every record dropped before the write is counted in `empty` or `outOfBounds`.
`duplicates`, `unparsable`, `whiteListSkipped` and `blackListSkipped` are **also** counted inside
`empty` (see 4).

**Suggested fix.** In destination-only mode, count each record written as a success. It could be a
separate `written` field if `success` must keep meaning "accepted by Mixpanel". Snowcat will then
use the engine's number instead of deriving one.

---

## 4. (Note) Dropped records are counted twice across the summary fields

A record dropped by dedupe, a whitelist or blacklist, or a parse failure increments its own counter
(`duplicates`, `whiteListSkipped`, …). It then becomes an empty record, so the empty filter also
increments `empty`. Measured on 3.4.1 and 3.6.2:

| case | total | empty | own counter | written |
|---|---|---|---|---|
| `eventWhitelist`, 1 unparsable line | 102 | 78 | whiteListSkipped 77, unparsable 1 | 24 |
| `dedupe`, 30 repeats | 130 | 30 | duplicates 30 | 100 |

This may be intended. But anyone who adds the summary fields together counts each drop twice.
Document it in the summary types, or stop the double count.
