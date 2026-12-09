# Cloud Run runtime account (etl-lte)

This page covers only the hosted web UI (`ui/server.js`), deployed by `cloudbuild.yaml` / `deploy.sh`
as the Cloud Run service `etl-lte`. The npm library does not use it.

Since 2026-12-08 the service runs as its own least-privilege account,
`etl-lte-prod-ak@mixpanel-gtm-training.iam.gserviceaccount.com`, instead of the project's default
compute account. `cloudbuild.yaml` passes `--service-account`, so a redeploy keeps it.

## What the UI calls with its runtime identity (ADC)

- Snowcat queuer (Cloud Run, IAM-protected): ID token for `SNOWCAT_URL`, `ui/server.js:85-117`, used by
  `POST /snowcat/request` (`ui/server.js:1380-1442`). Role: `roles/run.invoker` on that service only.
- Cloud Storage, bucket `snowcat`, list only under `etl_ui_jobs/` (`GET /browse-gcs`,
  `ui/server.js:2272-2318`). Role: `roles/storage.objectViewer` on that bucket.
- Secret Manager: Cloud Run reads the Slack alert webhook secret bound in `cloudbuild.yaml`.
  Role: `roles/secretmanager.secretAccessor` on that one secret.
- Logs go to stdout (`@google-cloud/pino-logging-gcp-config`), so no logging role.

User-supplied `gs://` sources and destinations use `gcsCredentials` (a key file the user provides,
`components/parsers.js`, `components/exporters.js`, `components/destination-writer.js`) when set.
Without it they fall back to the runtime account, which has no access to other buckets. Grant
`objectViewer` (read) or `objectUser` (write) on a specific bucket if a hosted job needs one.

## Local runs, no keys

The maintainer impersonates the account instead of using a key:
`gcloud auth application-default login --impersonate-service-account=etl-lte-prod-ak@mixpanel-gtm-training.iam.gserviceaccount.com`
