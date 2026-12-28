# TODO

Small tasks for later: each fits in one session and needs no plan. Newest first. Remove a task when it ships.
A task that needs a spec becomes a plan in `plans/active/`.

One section per task: `## <task> (<priority>; noted <yyyy-mm-dd>)`, then what to do and how to check it.

## Fix the service name in docs/web-ui.md (low priority; noted 2026-12-27)

The Deployment section runs `gcloud run services update mixpanel-import`. The service is `etl-lte` (`cloudbuild.yaml`).
Check: `grep -n "services update" docs/web-ui.md` names `etl-lte`.

## Fix old plan paths in code comments (low priority; noted 2026-12-27)

Four comments name `plans/original-to-simplified/` or `plans/identity-replay-ui/`. Both folders are now in
`plans/completed/`. Check: `grep -rnE "plans/(original|identity)" components ui tests` prints nothing.
