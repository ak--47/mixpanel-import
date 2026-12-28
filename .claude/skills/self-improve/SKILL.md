---
name: self-improve
description: |
  Review recent work and friction in mixpanel-import, then propose fixes to AGENTS.md, skills, tests and docs. Use when AK
  says "self-improve", "self improve", "what keeps going wrong", "improve this repo", or on /self-improve. Reports
  first; changes only what AK picks.
---

# self-improve

One run reviews what happened in this repo since the last run, finds what keeps going wrong, and proposes fixes.
AK picks which fixes to make.

## 1. The window

Find the last run: `git log -1 --format=%as --grep='^self-improve run'`. The window starts at its date and ends now.
No run yet: use the last 30 days.

## 2. Evidence

Collect each stream for the window:

- **MEMORY.md**: entries in the window. Look for reversed decisions, and the same area twice. Also look for entries
  that only repeat git: they show an agent that did not follow the Memory rules.
- **Git**: `git log --since=<start> --stat`. Look for fix-ups, reverts, and files changed in many commits.
- **TODO.md and `plans/`**: tasks that stay open, plans in `active/` with no recent commit, plans in `abandoned/`.
- **Checks**: this repo has no CI. Run `/verify` and note each failure and its cause.
- **Agent friction**: repeated fixes to one area in git, rules in `AGENTS.md` that the code contradicts.
- **Production logs**: errors and crashes of the web UI (`/logs`).
- **Releases**: patch versions in `CHANGELOG.md` that fix the version before them.

## 3. Findings

For each problem, write one finding: what happened (with the evidence: commit, entry, run), why it keeps
happening, and the smallest fix. A fix is one of these:

- an `AGENTS.md` rule or gotcha (the agent did the wrong thing because nothing said otherwise)
- a skill change (a step that is missing, wrong or slow)
- a test (a bug that came back)
- a doc fix (a doc the code no longer backs)
- a TODO or a plan (the fix is bigger than this run)

Rank findings by cost: time lost, bugs shipped, AK's corrections.

## 4. AK picks

Show the findings as a numbered list. Make only the fixes AK picks. Each fix follows the repo's normal rules
(`/verify` before a commit).

## 5. Record the run

Start the commit message with `self-improve run`, then the window, the findings count and the fixes made. The next
run finds it there. Add a `MEMORY.md` entry only for a decision AK made in the run, with the reason.
