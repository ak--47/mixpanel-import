---
name: verify
description: |
  Run mixpanel-import's fixed checks before a commit, PR, deploy or npm publish: typecheck, ESLint, oxlint, the memory
  cap, the offline Jest suites and the package contents. Use when AK says "verify", "run checks", "check everything",
  before /deploy or /wrap, or after a change. Reports each check pass or fail.
---

# verify

This repo has no CI. These checks are the only gate. Run every one. Checks 1 to 4 do not depend on each other, so
run them at the same time. Fix the cause of a failure, then run the checks again.

## 1. Types, ESLint and the memory cap

```bash
npm run validate
```

Exit 0. It runs `tsc`, `eslint` and `scripts/check-memory-cap.mjs`.

## 2. oxlint

```bash
npm run lint:oxlint
```

Exit 0. Warnings are known. A new error is a fail.

## 3. Offline tests

```bash
node --no-warnings --experimental-vm-modules node_modules/jest/bin/jest.js --watchAll=false \
  --testPathIgnorePatterns /node_modules/ int.optional sanity.test '/cloud\.test' vendor.test
```

Every suite passes. These suites use local servers and mocks. They need no credentials and no internet.

Three tests in `tests/unit.test.js` read `./testData/events-small.json`, which is gitignored. In a fresh clone or a
worktree they fail with "File or directory does not exist". Copy that one file (525 bytes) from a checkout
that has it.

`npm test` never exits (watch mode). `npx jest` cannot load the ESM-only packages.

## 4. Package contents

```bash
npm pack --dry-run --ignore-scripts 2>&1 | grep -E 'MEMORY|TODO|AGENTS|memory-archive|plans/|\.claude|credentials|\.env'
```

It prints nothing (`grep` exits 1). `files` in `package.json` decides what ships, not `.npmignore`.

## 5. Tests that only AK runs

| Suite | Why |
|---|---|
| `tests/int.optional.test.js`, `tests/sanity.test.js` | need `.env`, and write to live Mixpanel projects |
| `tests/cloud.test.js` | needs cloud credentials, and reads and writes real buckets |
| `tests/vendor.test.js` | needs the large files in `testData/` |

Never run them on your own. Say in the report that they did not run.

## Rules

- Never add a disable comment, `any`, `@ts-ignore` or a skipped test to make a check pass. Fix the cause.
- `Cannot find module` or `command not found`: run `npm ci`, then run the checks again.
- Report each check with its result: pass, or fail with the first error lines.
