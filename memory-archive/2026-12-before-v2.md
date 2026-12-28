# MEMORY

Running log of shipped work + decisions. Newest first. Update every
session: what shipped, what was decided, what broke and how it was
fixed.

## decisions

## shipped

- 2026-12-26: recorded what the web UI measures, docs only. Detail: docs/internal/success-metrics.md.
- 2026-12-19: v3.8.0 security audit (not published). stream-json 3.9.0 loaded lazily (`components/json-array.js`); web UI origin check, job-id path guard, loopback bind, log redaction; Jest 30. Decided: stream-json stays lazy so CJS consumers never load ESM at require time. Detail: CHANGELOG 3.8.0, local `plans/security-audit-2026-12.md`.
- 2026-12-18: started this file; `scripts/check-memory-cap.mjs` (cap 5,000 words) runs in `npm run validate`.
