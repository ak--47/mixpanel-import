---
name: deploy
description: |
  Ship a finished change in mixpanel-import: verify, commit, PR, merge, then the two releases that AK starts by hand (the
  etl-lte web UI on Cloud Run, and the npm package), and confirm each is live. Use when AK says "deploy", "ship it",
  "push and merge", "release", "publish"; or on /deploy.
---

# deploy

This skill is `deploy`, not `ship`. Claude Code has a built-in `/ship` that hides a repo skill of that name.

A merge to `main` deploys nothing: this repo has no workflow. Two things ship by hand, from a clean and current `main`:

| Target | Command | Ship it when |
|---|---|---|
| Cloud Run service `etl-lte` | `./deploy.sh` or `npm run deploy` | the change touches what the web UI runs: `ui/`, `components/`, `vendor/`, `index.js`, `package*.json`, `Dockerfile`, `cloudbuild.yaml` |
| npm package `mixpanel-import` | `npm publish` | AK wants a release of the library or CLI |

A change to docs, plans, memory or agent files needs neither. The image leaves those files out.

## 1. Before the PR

- [ ] `/verify` passes.
- [ ] Every local change is in this ship, not only this session's. Read `git status` and ask AK about files you did not
      change.
- [ ] A release: `version` in `package.json` and `package-lock.json`, and a `CHANGELOG.md` section that marks each behavior
      change.
- [ ] A change to `components/mixpanel-noise.json`: snowcat's Go worker holds the same file, byte for byte. Tell AK.

## 2. PR and merge

```bash
git checkout -b <type>/<short-name>
git add <files> && git commit
git push -u origin <branch>
gh pr create --title "..." --body-file <file>
gh pr merge <n> --squash
```

The PR body says what changed, how you checked it, and what you did not do. No AI attribution: no Co-Authored-By
trailer for an AI tool, no "Generated with" footer. No checks run on a PR, so `/verify` is the gate.

## 3. Deploy etl-lte

Only when AK says so. Use the main checkout, on `main`, with `git status` clean. The upload takes the files on disk, not the
commit, gitignored files too. Look at the list first: no key, `.env` or `credentials.json` may be in it. One is there: stop
and tell AK. Do not deploy until the file is out of the folder or `.gcloudignore` and `.dockerignore` list it.

```bash
gcloud meta list-files-for-upload .
./deploy.sh
```

`deploy.sh` also sets the active gcloud project to `mixpanel-gtm-training`. `npm run deploy` uses the project that is active now.

Confirm it is live. The newest build is `SUCCESS`, and the ready revision is new and has all the traffic:

```bash
gcloud builds list --project=mixpanel-gtm-training --region=us-central1 --limit=1 \
  --filter='substitutions._SERVICE_NAME=etl-lte' --format='value(createTime,status)'
gcloud run services describe etl-lte --project=mixpanel-gtm-training --region=us-central1 \
  --format='value(status.latestReadyRevisionName,status.traffic)'
```

`/health` is behind Google sign-in (IAP). `curl` gets a 302 or a 401, which does not show a problem. AK opens it in a browser.
Then run the errors query in `/logs`.

## 4. Publish to npm

AK runs `npm publish`: it needs AK's npm login. A published version cannot be replaced. Confirm it:

```bash
npm view mixpanel-import version
```

## 5. After it is live

- Move a finished plan to `plans/completed/`. Remove finished tasks from `TODO.md`.
- Did AK make a decision, or did you learn something git does not show? Add it to `MEMORY.md` with the reason. If
  not, add nothing: git and `CHANGELOG.md` have what shipped.

## Rules

- Never deploy or publish from a dirty tree, a worktree or an unmerged branch.
- A permission prompt or a refused merge: stop and tell AK the exact command. Do not work around it.
