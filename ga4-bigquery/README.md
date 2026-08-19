# Avenlight GA4 BigQuery Connector

This folder contains a finite-running Python connector for daily Google
Analytics 4 exports in BigQuery. Each execution reads a rolling window of GA4
daily tables, converts page-session rows to the Avenlight ingestion shape,
uploads bounded batches sequentially, and exits.

The connector is intended to run as one task in a Cloud Run Job. It does not
start an HTTP server or listen on a port.

## Requirements

- Python 3.12
- A Google Cloud identity that can run BigQuery jobs and read the GA4 dataset
- GA4 BigQuery Export with `events_YYYYMMDD` daily tables
- An Avenlight ingestion URL and scoped API token

Application Default Credentials are used for BigQuery. Do not create or mount a
service-account key file.

## Configuration

The following environment variables are required:

| Variable | Description |
| --- | --- |
| `BIGQUERY_PROJECT_ID` | Google Cloud project containing the GA4 export |
| `GA4_DATASET_ID` | GA4 dataset, such as `analytics_123456789` |
| `GA4_TIME_ZONE` | IANA time zone configured on the GA4 property |
| `AVENLIGHT_INGESTION_URL` | Complete Avenlight batch-ingestion endpoint |
| `AVENLIGHT_API_TOKEN` | Scoped bearer token; supply from Secret Manager in Cloud Run |

Optional configuration:

| Variable | Default | Description |
| --- | --- | --- |
| `SYNC_DAYS` | `4` | Inclusive number of completed GA4 calendar days to re-query |
| `BATCH_SIZE` | `500` | Maximum number of events in one upload |
| `CONVERSION_EVENTS` | `generate_lead,purchase` | Comma-separated conversion event names |

The synchronization window always ends yesterday in `GA4_TIME_ZONE`. Re-querying
completed days captures late GA4 arrivals, so the ingestion endpoint must apply
its idempotency and page-session upsert semantics.

## Install and run locally

Create the locked Python 3.12 environment and install the connector with its
test dependencies:

```shell
uv sync --extra test
```

Authenticate Application Default Credentials for local development:

```shell
gcloud auth application-default login
```

Set the required environment variables, keeping the actual token outside shell
history where possible:

```shell
export BIGQUERY_PROJECT_ID="your-project"
export GA4_DATASET_ID="analytics_123456789"
export GA4_TIME_ZONE="America/Chicago"
export AVENLIGHT_INGESTION_URL="https://api.example.com/ingestion/ga4"
read -rs AVENLIGHT_API_TOKEN
export AVENLIGHT_API_TOKEN
```

Run one synchronization:

```shell
uv run avenlight-ga4-bigquery
```

Any configuration, query, transformation, or upload error propagates and makes
the process exit non-zero.

## Ingestion request

The connector sends the token in the `Authorization: Bearer <token>` header and
posts this JSON envelope for each zero-based batch:

```json
{
  "source": "ga4_bigquery",
  "sync_window": {
    "start_suffix": "20260720",
    "end_suffix": "20260723"
  },
  "batch_number": 0,
  "events": [],
  "idempotency_key": "sha256..."
}
```

The idempotency key is a deterministic SHA-256 digest of the source project,
dataset, window, batch number, and event content. Tokens and payload bodies are
never logged.

## Test

Run the focused unit suite:

```shell
uv run pytest
```

The tests do not require Google Cloud or Avenlight access. The BigQuery query
itself must also be validated against a development GA4 export before
production use.

## Container image

Build the Python 3.12 image:

```shell
docker build -t avenlight-ga4-bigquery .
```

The image installs only the BigQuery and HTTP clients, runs as a non-root user,
and exposes no port.

## Deploy as a Cloud Run Job

The examples below use shell placeholders. Create an Artifact Registry
repository once, then build and publish the image:

```shell
gcloud artifacts repositories create CONNECTOR_REPOSITORY \
  --repository-format=docker \
  --location=REGION

gcloud builds submit \
  --tag REGION-docker.pkg.dev/PROJECT_ID/CONNECTOR_REPOSITORY/ga4-bigquery:VERSION
```

Create the API-token secret without putting its value in deployment
configuration:

```shell
gcloud secrets create avenlight-api-token --replication-policy=automatic
gcloud secrets versions add avenlight-api-token --data-file=-
```

Grant the Cloud Run Job service account Secret Manager Secret Accessor for the
token, BigQuery Job User on the query project, and BigQuery Data Viewer on the
GA4 dataset. Then create the single-task job:

```shell
gcloud run jobs create avenlight-ga4-bigquery \
  --image=REGION-docker.pkg.dev/PROJECT_ID/CONNECTOR_REPOSITORY/ga4-bigquery:VERSION \
  --region=REGION \
  --service-account=CONNECTOR_SERVICE_ACCOUNT \
  --tasks=1 \
  --max-retries=2 \
  --task-timeout=60m \
  --set-env-vars=BIGQUERY_PROJECT_ID=PROJECT_ID,GA4_DATASET_ID=GA4_DATASET_ID,GA4_TIME_ZONE=GA4_TIME_ZONE,AVENLIGHT_INGESTION_URL=AVENLIGHT_INGESTION_URL \
  --set-secrets=AVENLIGHT_API_TOKEN=avenlight-api-token:latest
```

Run and inspect one manual execution before scheduling it:

```shell
gcloud run jobs execute avenlight-ga4-bigquery \
  --region=REGION \
  --wait
```

Confirm that the execution queried the expected daily tables, all batches were
accepted, a second execution did not create duplicate page sessions, and the job
exited successfully.

Only after manual acceptance, grant a scheduler service account permission to
run the job and create the schedule:

```shell
gcloud scheduler jobs create http avenlight-ga4-bigquery-daily \
  --location=REGION \
  --schedule="0 6 * * *" \
  --time-zone=GA4_TIME_ZONE \
  --uri="https://run.googleapis.com/v2/projects/PROJECT_ID/locations/REGION/jobs/avenlight-ga4-bigquery:run" \
  --http-method=POST \
  --oauth-service-account-email=SCHEDULER_SERVICE_ACCOUNT
```

Cloud Scheduler triggers the job; it does not call a connector HTTP endpoint.
