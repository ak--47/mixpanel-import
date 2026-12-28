# MEMORY

Why this repo is the way it is. Git has what changed; never repeat it here. Newest first in each section. The rules
are in the Memory section of `AGENTS.md`.

Entry shape: `- <yyyy-mm-dd>: <what was decided or learned>. Why: <the reason>. Rejected: <what, and why not>.`

## Decisions

- 2026-12-27: `plans/` stays out of git, and `MEMORY.md`, `TODO.md` and `memory-archive/` are in git. Why: AK's rule for
  every public repo is "plans private, memory public".
- 2026-12-19: stream-json 3 loads on first use, in `components/json-array.js`, never at require time. Why: it is ESM-only,
  and `require('mixpanel-import')` must load no ESM for CommonJS users.

## Learned

- 2026-12-27: a root `.npmignore` does not override `files` in `package.json`. Seen: `.npmignore` lists `docs/`, and
  `npm pack` still ships `docs/*.md`. So `files` alone decides what the package holds.

Archive: [2026-12-before-v2.md](memory-archive/2026-12-before-v2.md)
