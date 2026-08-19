# GA4 BigQuery Connector: Minimal v0 Implementation Plan

## Outcome

Build a scheduled, finite-running Python connector that:

1. Queries GA4 event exports in BigQuery.
2. Transforms each result row into the ingestion API payload.
3. Uploads payloads to Avenlight in batches.

The connector runs as a single-task Cloud Run Job. Cloud Scheduler triggers the
job on a cron schedule. Each execution completes its synchronization work and
exits; it does not start an HTTP server or remain running.

## Assumptions

- The Avenlight ingestion endpoint and request contract already exist.
- The ingestion API supports the agreed batch and idempotency semantics.
- An Avenlight API token has already been generated and is scoped appropriately.
- GA4 BigQuery Export is enabled and produces `events_YYYYMMDD` daily tables.
- The Cloud Run Job service account can run BigQuery jobs and read the GA4
  dataset.
- The first version uses one Cloud Run task and processes batches sequentially.

## Scope

### Included

- Daily GA4 `events_*` tables; no intraday synchronization.
- Environment-variable configuration.
- Application Default Credentials for BigQuery.
- Bearer-token authentication with Avenlight.
- A configurable rolling synchronization window to capture late GA4 events.
- Sessionized page rows matching the current Avenlight `PageSession` shape.
- Sequential, bounded batch uploads.
- Unit tests for deterministic Python transformation and batching.
- A Docker image that exits with code `0` on success and non-zero on failure.

### Excluded

- Backend ingestion endpoint or token-generation work.
- An HTTP server, health endpoint, or continuously running process.
- Connector-side checkpoints, cursors, or a state database.
- Intraday or real-time GA4 export support.
- Parallel Cloud Run tasks or concurrent uploads.
- YAML configuration.
- Terraform or other infrastructure-as-code.
- Dataset discovery, an onboarding UI, or customer-specific CRM filters.
- A custom retry framework. Cloud Run Job retries and the ingestion contract's
  idempotency behavior handle whole-execution retries.

## Minimal Connector Structure

```text
avenlight-connectors/
├── .gitignore
├── LICENSE
├── README.md
└── ga4-bigquery/
    ├── connector.py
    ├── query.sql
    ├── tests/
    │   └── test_connector.py
    ├── pyproject.toml
    ├── Dockerfile
    ├── .dockerignore
    ├── README.md
    └── IMPLEMENTATION_PLAN.md
```

Keep all runtime code in `connector.py` for v0. Split it only when the single
file becomes difficult to navigate.

## Configuration

Required environment variables:

```text
BIGQUERY_PROJECT_ID
GA4_DATASET_ID
GA4_TIME_ZONE
AVENLIGHT_INGESTION_URL
AVENLIGHT_API_TOKEN
```

Optional environment variables:

```text
SYNC_DAYS=4
BATCH_SIZE=500
CONVERSION_EVENTS=generate_lead,purchase
```

Rules:

- Validate the project and dataset identifiers before interpolating them into
  the BigQuery table identifier. BigQuery parameters cannot replace table
  identifiers.
- Bind date suffixes and conversion event names as BigQuery query parameters.
- Read `AVENLIGHT_API_TOKEN` from Secret Manager in Cloud Run. Never put it in
  the image, repository, logs, or ordinary deployment configuration.
- Use `GA4_TIME_ZONE` when calculating the calendar window because GA4 daily
  tables follow the Analytics property's time zone.

## Runtime Design

### Entry point

`connector.py` should expose these small functions:

```python
def load_config() -> Config: ...
def calculate_table_suffixes(config: Config) -> tuple[str, str]: ...
def query_bigquery(config: Config) -> Iterable[Mapping[str, object]]: ...
def transform_row(row: Mapping[str, object]) -> dict[str, object]: ...
def transform_batches(rows, batch_size: int) -> Iterable[list[dict]]: ...
def upload_batch(config: Config, batch_number: int, events: list[dict]) -> None: ...
def main() -> None: ...
```

`Config` can be a standard-library dataclass. Do not add a settings dependency
for six environment variables.

### Execution flow

```python
def main() -> None:
    config = load_config()
    rows = query_bigquery(config)

    for batch_number, events in enumerate(
        transform_batches(rows, config.batch_size)
    ):
        upload_batch(config, batch_number, events)
```

Let failures propagate out of `main()`. An invalid configuration, failed
BigQuery job, invalid transformed row, or failed upload must make the Cloud Run
Job exit non-zero.

## Step 1: Query BigQuery

Use `google.cloud.bigquery.Client()` without a credentials file. Cloud Run's
service account is resolved through Application Default Credentials.

The query in `query.sql`:

- Reads only `session_start`, `page_view`, and configured conversion events.
- Builds a stable session ID from `user_pseudo_id` and `ga_session_id`.
- Orders events with the GA4 batch-ordering fields.
- Produces one row per page view.
- Associates subsequent conversion events with the current page view.
- Preserves repeated visits to the same page.
- Returns columns matching the current `PageSession` model, excluding its
  database-generated `id`.

For v0, calculate an inclusive window ending on yesterday in the configured GA4
time zone. With the default `SYNC_DAYS=4`, re-query the previous four calendar
days so late GA4 arrivals are sent again. The ready ingestion contract must make
this safe to repeat.

Stream or iterate over the BigQuery result rather than converting the complete
result into a list.

## Step 2: Transform Rows

The SQL performs GA4-specific sessionization. Python transformation owns only
the ingestion boundary:

- Convert BigQuery `Row` values to ordinary dictionaries.
- Serialize timestamps using the exact ingestion contract format.
- Preserve booleans and integers rather than stringifying them.
- Validate required fields such as `session_id`,
  `page_hit_number_by_session`, `visit_start_time`, and `ga_page_path`.
- Drop or fail on unusable rows according to the ingestion contract. Prefer
  failing loudly if silently dropping a row could corrupt path data.
- Accumulate no more than `BATCH_SIZE` events before yielding a batch.

Do not introduce a second canonical event model in the connector. The ingestion
contract is the canonical payload shape.

## Step 3: Upload Batches

Use one shared `httpx.Client` for an execution:

- Send the API token as `Authorization: Bearer <token>`.
- Use a finite connect and request timeout.
- Send the batch envelope required by the ready ingestion contract.
- Include the contract's batch number, source identifier, synchronization
  window, and idempotency value where required.
- Call `raise_for_status()` and treat every non-success response as a failed job.
- Log batch numbers and event counts, but never payload bodies or tokens.
- Upload sequentially. Do not add concurrency in v0.

Do not implement connector-side exponential backoff initially. A failed upload
fails the execution, and Cloud Run retries the idempotent job according to its
configured retry policy.

## Packaging

Use Python 3.12 with these runtime dependencies only:

```text
google-cloud-bigquery
httpx
```

Add `pytest` as an optional test dependency. Configure a console script such as:

```toml
[project.scripts]
avenlight-ga4-bigquery = "connector:main"
```

The Docker image should:

1. Copy `pyproject.toml`, `connector.py`, and `query.sql`.
2. Install the project.
3. Run as a non-root user.
4. Use `avenlight-ga4-bigquery` as its entry point.
5. Expose no port.

## Tests

Keep one focused test file. Cover:

- Required environment-variable validation.
- Date suffix calculation in the configured GA4 time zone.
- BigQuery row-to-JSON conversion.
- Timestamp, boolean, integer, and nullable-field serialization.
- Rejection of missing session IDs or page paths.
- Exact batch boundaries for zero, one, full, and partial batches.
- Exact ingestion envelope shape using a mocked HTTP transport.
- Propagation of an ingestion API error.

Do not mock the entire BigQuery client hierarchy. Test query invocation with a
small fake result iterator, and validate the SQL against a real development GA4
dataset during the manual acceptance run.

## Implementation Order

1. Add `pyproject.toml`, the console entry point, and the minimal Dockerfile.
2. Implement `Config`, environment validation, and date suffix calculation.
3. Load `query.sql`, bind query parameters, and iterate BigQuery rows.
4. Implement row serialization and batch generation.
5. Implement authenticated sequential upload using the existing API contract.
6. Wire the three operations together in `main()`.
7. Add the focused unit tests.
8. Document local execution and Cloud Run Job deployment in `README.md`.
9. Build the image and run one end-to-end synchronization against development.
10. Configure Cloud Scheduler only after the manual execution succeeds.

## Completion Criteria

The minimal connector is complete when:

- The image builds without installing unused dependencies.
- A Cloud Run Job execution queries a real GA4 BigQuery dataset.
- Every query row is transformed into the exact ready ingestion contract.
- All batches are accepted by Avenlight using the generated API token.
- Re-running the same synchronization window does not create duplicate data.
- A query or upload failure causes a non-zero job result.
- The job exits after processing and never listens on a network port.
- No credentials or customer-specific identifiers are committed.
- The focused unit tests pass.
