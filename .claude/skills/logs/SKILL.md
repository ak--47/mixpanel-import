---
name: logs
description: |
  Read the production logs of mixpanel-import's web UI (Cloud Run service etl-lte in mixpanel-gtm-training). Use when AK
  says "logs", "check the logs", "what failed", "why did X error", or pastes an etl-lte error alert; or on /logs.
  Read-only.
---

# logs

The web UI runs as the Cloud Run service `etl-lte`, in GCP project `mixpanel-gtm-training`, region `us-central1`. Cloud
Logging keeps 30 days. The CLI and the npm library log only on the user's machine.

The service often has no traffic. An empty result can be correct: use a longer `--freshness` before you decide.

## Quick read: the last day

```bash
gcloud logging read \
  'resource.type="cloud_run_revision" AND resource.labels.service_name="etl-lte" AND logName=~"run.googleapis.com%2F(stdout|stderr|requests)$" AND severity>=DEFAULT' \
  --project=mixpanel-gtm-training --limit=50 --format=json --freshness=1d
```

The app's text is in `jsonPayload.message`. Lines from npm and Node are in `textPayload`.

## Errors only

```bash
gcloud logging read \
  'resource.type="cloud_run_revision" AND resource.labels.service_name="etl-lte" AND logName=~"run.googleapis.com%2F(stdout|stderr|requests)$" AND severity>=ERROR' \
  --project=mixpanel-gtm-training --limit=50 --format=json --freshness=7d
```

The `logName` line keeps out audit entries, which can hide the app. It also hides Cloud Run's own lines, such as a container
that ran out of memory: take it out to see them.

A crash that Node prints to stderr has no severity, so this filter misses it. Use the quick read for a crash.

## One job

Each job logs with its id:

```bash
gcloud logging read \
  'resource.type="cloud_run_revision" AND resource.labels.service_name="etl-lte" AND jsonPayload.jobId="<job id>"' \
  --project=mixpanel-gtm-training --limit=200 --format=json --freshness=30d
```

## Common lines

- `npm error signal SIGTERM`, `npm error command failed`: Cloud Run stopped an instance. This is normal, not a failure.
- `GatekeeperAuthorizer.AuthorizeUser` at ERROR, in the audit log: not from the app. The `logName` line hides it.
- App lines at ERROR or higher also go to Slack (`ui/slack-alerts.js`): a repeated message once per 30 minutes, and at most
  20 posts an hour. Count errors here, not in Slack.

## Rules

- Read-only. Never change a service or a log setting from this skill.
- Logs can hold customer data and tokens. Quote only what the task needs, and never paste a token or key.
- Save big reads to a file (`> ~/tmp/logs-etl-lte.json`) and read the file, not the terminal.
