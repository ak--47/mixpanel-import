# Event batches that Mixpanel rejects whole are counted as neither success nor failed

Status: FIXED in 3.7.4 (2026-12-08). Written 2026-12-08 from DM4 production logs. Target: patch release 3.7.4.
AK publishes to npm. DM4 holds a release until this ships.

## Problem

For `recordType: 'event'` and `'scd'`, the importer counts a batch only through two fields of
the `/import` response:

- `success += res.num_records_imported || 0`
- `failed += res.failed_records?.length || 0`

Some responses reject a whole batch and carry neither field. Examples: a 401 for a bad or
wrong-region token, a 5xx after the retries run out, a network error after the retries run
out, or a body that is not JSON. Every record in that batch then adds 0 to `success` and 0 to
`failed`. The records disappear from the counts. A caller that checks `failed === 0` reads
the import as clean.

The reason survives in only one place: `job.errors` (message → count), filled by `job.store()`.
`clientErrors` stays 0 for a final 4xx too, because both transports count `clientErrors` only
on a retry.

## Evidence

### DM4 production (dungeon-master 1.9.0, mixpanel-import 3.6.2, undici transport, 35 workers)

DM4 compares each stream's receipt with what it generated. Over 68 Sends from 2026-11-08 to
2026-12-07, two did not reconcile:

| Date (UTC) | Events generated | `success` | `failed` | Not counted |
|---|---|---|---|---|
| 2026-12-01 20:44 | 991,951 | 834,000 | 0 | 157,951 |
| 2026-12-07 14:52 | 1,414,007 | 0 | 0 | 1,414,007 |

- On 2026-12-07, profiles in the same run reported `success: 5000, failed: 0`. Only events were lost.
- The import stage ran 85 s, which is the normal rate for 1.4M events, so the batches were sent.
- `834,000` is exactly 417 × 2,000. That fits whole batches counted and whole batches not counted.
- The user gave a token and no project ID, with region `US`. The likely cause is an EU token
  sent to the US endpoint. That is not confirmed.

### Reproduction on 3.7.3 (2026-12-08)

The script sends 3 events with a token that has the right format but belongs to no US project:

```js
import mp from 'mixpanel-import';
const now = Math.floor(Date.now() / 1000) - 3600;
const data = Array.from({ length: 3 }, (_, i) => ({ event: 'probe',
	properties: { distinct_id: `u${i}`, time: now, $insert_id: `probe-${i}-${now}` } }));
const r = await mp({ token: '0123456789abcdef0123456789abcdef' }, data,
	{ recordType: 'event', abridged: false, verbose: false, showProgress: false, maxRetries: 0 });
console.log({ success: r.success, failed: r.failed, total: r.total, clientErrors: r.clientErrors, errors: r.errors, responses: r.responses });
```

Output:

```json
{
 "success": 0, "failed": 0, "total": 3, "requests": 1, "clientErrors": 0,
 "errors": { "Unauthorized, invalid project secret. See docs for more information: https://developer.mixpanel.com/reference/authentication#project-secret": 1 },
 "responses": [{ "num_records_imported": 0, "num_failed": 0, "error": "Unauthorized, invalid project secret. ...", "status": 0, "code": 401 }]
}
```

## Where the bug is

Both transports have the same event/SCD block:

- got transport, `flushToMixpanel`: `components/importers.js` lines 220–229
  (`job.success += res.num_records_imported || 0; job.failed += res?.failed_records?.length || 0;`).
- undici transport, `flushToMixpanelWithUndici`: `components/importers.js` lines 486–501.
  **undici is the default transport, and DM4 uses it.**

The user/group block under each one is already correct. It adds the batch's own length to
`failed` when the response is an error (fixed in 3.6.2, `c0b832a`). Use it as the model.

Two related facts:

1. **A 2xx can also leave records uncounted.** dungeon-master sends `strict: false`. With strict
   off, `/import` may answer 200 with `num_records_imported` lower than the batch length and no
   `failed_records`. The current code counts that gap nowhere either. Measure this before you
   assume it happens, but the fix below covers it.
2. **`clientErrors` / `serverErrors` count retries only.** A final 401 or 400 that is not retried
   does not move `clientErrors`. Fix this only if it is a small change. The counting fix comes first.

## Required change

For `event` and `scd`, make each response account for its whole batch:

```
batchLength = batch.length            // batch is an array here; see pipelines.js:515
imported    = res.num_records_imported || 0
rejected    = res.failed_records?.length || 0
unaccounted = batchLength - imported - rejected
success += imported
failed  += rejected + max(unaccounted, 0)
```

- When `unaccounted > 0`, add an entry to `job.errors` that names the cause. Use the response's
  `error` text when it has one. Otherwise use a fixed message, for example
  `"<n> records not confirmed by /import (HTTP <code>)"`. Do not count a message twice when
  `job.store()` already added it for the same response.
- Use the batch passed to this call. Never use `job.lastBatchLength`: 35 workers overwrite it
  (the 3.6.2 bug).
- Apply it in BOTH transports. Put the arithmetic in one helper that both call, so they cannot
  drift apart.
- Leave the user/group block as it is.
- Leave `strict: true` behaviour as it is. A 400 with `failed_records` must still count each
  failed record once, and the valid records in that batch as `success`.

Result: for every event/SCD import, `success + failed === records sent in batches`.
`empty`, `duplicates`, `outOfBounds`, the white/black-list counts and `unparsable` are dropped
before batching, so they stay out of this sum. DM4 adds them back when it reconciles.

## Tests

Put these with `tests/pools.test.js`, which already runs local HTTP servers against the undici
path. Add got-transport cases too (`transport: 'got'`). Use real local servers, not mocks.

| Case | Server answer | Expected |
|---|---|---|
| Whole-batch auth failure | 401, JSON `{error, status: 0}` | `success 0`, `failed = batch`, error message counted |
| Retries run out | 503 every time, `maxRetries: 1` | `failed = batch` |
| Body is not JSON | 502 with HTML body, no retries | `failed = batch` |
| Strict partial | 400 with `num_records_imported: 1998`, 2 `failed_records` | `success 1998`, `failed 2`, no double count |
| Non-strict short count | 200 with `num_records_imported` below batch length | gap counted in `failed` |
| Concurrency | 5 batches over 8 workers, alternating 200 / 401 | `success + failed === total sent` |
| Healthy | 200, `num_records_imported` = batch length | `failed 0`, `errors` empty |

## Release

- Patch release 3.7.4, with a CHANGELOG line that says counts changed and no data changed.
  Callers that read `failed === 0` as "all good" now see real failures.
- dungeon-master 1.9.0 depends on `^3.6.2`, so it does not need a new release. DM4 runs
  `npm update mixpanel-import --min-release-age=0` and commits its lockfile.
- Optional later: raise dungeon-master's floor to `^3.7.4` in its next release.

## Done means

- The reproduction script above prints `failed: 3` on the new version.
- The tests above pass on both transports.
- `npm test` passes, apart from the slow live-network tests the repo already calls out.
