"""Scheduled, finite-running GA4 BigQuery connector for Avenlight."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import sys
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlparse
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import httpx

try:
    from google.cloud import bigquery
except ImportError:  # Allows non-query helpers to load without the BigQuery client.
    bigquery = None  # type: ignore[assignment]


LOGGER = logging.getLogger(__name__)
SOURCE = "ga4_bigquery"
DEFAULT_SYNC_DAYS = 4
DEFAULT_BATCH_SIZE = 500
DEFAULT_CONVERSION_EVENTS = ("generate_lead", "purchase")
HTTP_TIMEOUT = httpx.Timeout(60.0, connect=10.0)

_PROJECT_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9.:-]{0,1023}$")
_DATASET_ID_PATTERN = re.compile(r"^[A-Za-z0-9_]{1,1024}$")
_REQUIRED_ROW_FIELDS = (
    "session_id",
    "page_hit_number_by_session",
    "visitor_id",
    "visit_id",
    "client_id",
    "visit_start_time",
    "ga_page_path",
    "form_submission",
    "num_of_sub_in_session",
)


@dataclass(frozen=True, slots=True)
class Config:
    """Runtime configuration loaded from environment variables."""

    bigquery_project_id: str
    ga4_dataset_id: str
    ga4_time_zone: str
    avenlight_ingestion_url: str
    avenlight_api_token: str
    sync_days: int = DEFAULT_SYNC_DAYS
    batch_size: int = DEFAULT_BATCH_SIZE
    conversion_events: tuple[str, ...] = DEFAULT_CONVERSION_EVENTS


def _required_environment_value(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise ValueError(f"Missing required environment variable: {name}")
    return value


def _positive_integer_environment_value(name: str, default: int) -> int:
    raw_value = os.environ.get(name, str(default)).strip()
    try:
        value = int(raw_value)
    except ValueError as error:
        raise ValueError(f"{name} must be a positive integer") from error
    if value <= 0:
        raise ValueError(f"{name} must be a positive integer")
    return value


def _validate_identifier(value: str, name: str, pattern: re.Pattern[str]) -> None:
    if not pattern.fullmatch(value):
        raise ValueError(f"{name} contains invalid characters")


def load_config() -> Config:
    """Load and validate connector configuration from the environment."""

    project_id = _required_environment_value("BIGQUERY_PROJECT_ID")
    dataset_id = _required_environment_value("GA4_DATASET_ID")
    ga4_time_zone = _required_environment_value("GA4_TIME_ZONE")
    ingestion_url = _required_environment_value("AVENLIGHT_INGESTION_URL")
    api_token = _required_environment_value("AVENLIGHT_API_TOKEN")

    _validate_identifier(
        project_id,
        "BIGQUERY_PROJECT_ID",
        _PROJECT_ID_PATTERN,
    )
    _validate_identifier(
        dataset_id,
        "GA4_DATASET_ID",
        _DATASET_ID_PATTERN,
    )

    try:
        ZoneInfo(ga4_time_zone)
    except ZoneInfoNotFoundError as error:
        raise ValueError(f"Unknown GA4_TIME_ZONE: {ga4_time_zone}") from error

    parsed_ingestion_url = urlparse(ingestion_url)
    if (
        parsed_ingestion_url.scheme not in {"http", "https"}
        or not parsed_ingestion_url.netloc
    ):
        raise ValueError("AVENLIGHT_INGESTION_URL must be an HTTP(S) URL")

    conversion_events = tuple(
        event.strip()
        for event in os.environ.get(
            "CONVERSION_EVENTS",
            ",".join(DEFAULT_CONVERSION_EVENTS),
        ).split(",")
        if event.strip()
    )
    if not conversion_events:
        raise ValueError("CONVERSION_EVENTS must contain at least one event name")

    return Config(
        bigquery_project_id=project_id,
        ga4_dataset_id=dataset_id,
        ga4_time_zone=ga4_time_zone,
        avenlight_ingestion_url=ingestion_url,
        avenlight_api_token=api_token,
        sync_days=_positive_integer_environment_value(
            "SYNC_DAYS",
            DEFAULT_SYNC_DAYS,
        ),
        batch_size=_positive_integer_environment_value(
            "BATCH_SIZE",
            DEFAULT_BATCH_SIZE,
        ),
        conversion_events=conversion_events,
    )


def calculate_table_suffixes(
    config: Config,
    *,
    now: datetime | None = None,
) -> tuple[str, str]:
    """Return the inclusive GA4 daily-table window ending yesterday."""

    ga4_time_zone = ZoneInfo(config.ga4_time_zone)
    if now is None:
        current_date = datetime.now(ga4_time_zone).date()
    else:
        if now.tzinfo is None or now.utcoffset() is None:
            raise ValueError("now must include a time zone")
        current_date = now.astimezone(ga4_time_zone).date()

    end_date = current_date - timedelta(days=1)
    start_date = end_date - timedelta(days=config.sync_days - 1)
    return start_date.strftime("%Y%m%d"), end_date.strftime("%Y%m%d")


def _load_query(config: Config) -> str:
    _validate_identifier(
        config.bigquery_project_id,
        "BIGQUERY_PROJECT_ID",
        _PROJECT_ID_PATTERN,
    )
    _validate_identifier(
        config.ga4_dataset_id,
        "GA4_DATASET_ID",
        _DATASET_ID_PATTERN,
    )

    query_path = Path(__file__).with_name("query.sql")
    if not query_path.is_file():
        query_path = (
            Path(sys.prefix)
            / "share"
            / "avenlight-ga4-bigquery"
            / "query.sql"
        )
    query = query_path.read_text(encoding="utf-8")
    return query.replace(
        "{{ project_id }}",
        config.bigquery_project_id,
    ).replace(
        "{{ dataset_id }}",
        config.ga4_dataset_id,
    )


def query_bigquery(
    config: Config,
    *,
    table_suffixes: tuple[str, str] | None = None,
) -> Iterable[Mapping[str, object]]:
    """Run the parameterized GA4 query and lazily yield its result rows."""

    if bigquery is None:
        raise RuntimeError("google-cloud-bigquery is required to query BigQuery")

    start_suffix, end_suffix = (
        table_suffixes or calculate_table_suffixes(config)
    )
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter(
                "start_suffix",
                "STRING",
                start_suffix,
            ),
            bigquery.ScalarQueryParameter(
                "end_suffix",
                "STRING",
                end_suffix,
            ),
            bigquery.ArrayQueryParameter(
                "conversion_events",
                "STRING",
                list(config.conversion_events),
            ),
        ]
    )
    client = bigquery.Client(project=config.bigquery_project_id)
    query_job = client.query(_load_query(config), job_config=job_config)
    yield from query_job.result()


def _serialize_value(field_name: str, value: object) -> object:
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError(f"{field_name} must include a time zone")
        return (
            value.astimezone(timezone.utc)
            .isoformat(timespec="microseconds")
            .replace("+00:00", "Z")
        )
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    raise TypeError(
        f"{field_name} has unsupported value type: {type(value).__name__}"
    )


def transform_row(row: Mapping[str, object]) -> dict[str, object]:
    """Convert one BigQuery row into a validated, JSON-ready event."""

    ordinary_row = dict(row.items())
    for field_name in _REQUIRED_ROW_FIELDS:
        if field_name not in ordinary_row:
            raise ValueError(f"Missing required field: {field_name}")
        if ordinary_row[field_name] is None or ordinary_row[field_name] == "":
            raise ValueError(f"Required field is empty: {field_name}")

    page_hit_number = ordinary_row["page_hit_number_by_session"]
    if (
        isinstance(page_hit_number, bool)
        or not isinstance(page_hit_number, int)
        or page_hit_number <= 0
    ):
        raise ValueError("page_hit_number_by_session must be a positive integer")

    visit_start_time = ordinary_row["visit_start_time"]
    if not isinstance(visit_start_time, datetime):
        raise ValueError("visit_start_time must be a datetime")

    form_submission = ordinary_row["form_submission"]
    if not isinstance(form_submission, bool):
        raise ValueError("form_submission must be a boolean")

    num_of_sub_in_session = ordinary_row["num_of_sub_in_session"]
    if (
        isinstance(num_of_sub_in_session, bool)
        or not isinstance(num_of_sub_in_session, int)
        or num_of_sub_in_session < 0
    ):
        raise ValueError("num_of_sub_in_session must be a non-negative integer")

    return {
        field_name: _serialize_value(field_name, value)
        for field_name, value in ordinary_row.items()
    }


def transform_batches(
    rows: Iterable[Mapping[str, object]],
    batch_size: int,
) -> Iterator[list[dict[str, object]]]:
    """Transform rows lazily and yield bounded event batches."""

    if batch_size <= 0:
        raise ValueError("batch_size must be a positive integer")

    batch: list[dict[str, object]] = []
    for row in rows:
        batch.append(transform_row(row))
        if len(batch) == batch_size:
            yield batch
            batch = []
    if batch:
        yield batch


def _ingestion_envelope(
    config: Config,
    batch_number: int,
    events: list[dict[str, object]],
    table_suffixes: tuple[str, str],
) -> dict[str, object]:
    start_suffix, end_suffix = table_suffixes
    envelope: dict[str, object] = {
        "source": SOURCE,
        "sync_window": {
            "start_suffix": start_suffix,
            "end_suffix": end_suffix,
        },
        "batch_number": batch_number,
        "events": events,
    }
    idempotency_material = {
        "bigquery_project_id": config.bigquery_project_id,
        "ga4_dataset_id": config.ga4_dataset_id,
        **envelope,
    }
    encoded_material = json.dumps(
        idempotency_material,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    envelope["idempotency_key"] = hashlib.sha256(encoded_material).hexdigest()
    return envelope


def upload_batch(
    config: Config,
    batch_number: int,
    events: list[dict[str, object]],
    *,
    client: httpx.Client | None = None,
    table_suffixes: tuple[str, str] | None = None,
) -> None:
    """Upload one batch and fail the execution for any non-success response."""

    if batch_number < 0:
        raise ValueError("batch_number must be non-negative")

    suffixes = table_suffixes or calculate_table_suffixes(config)
    envelope = _ingestion_envelope(
        config,
        batch_number,
        events,
        suffixes,
    )
    headers = {"Authorization": f"Bearer {config.avenlight_api_token}"}

    if client is None:
        with httpx.Client(timeout=HTTP_TIMEOUT) as owned_client:
            response = owned_client.post(
                config.avenlight_ingestion_url,
                headers=headers,
                json=envelope,
            )
    else:
        response = client.post(
            config.avenlight_ingestion_url,
            headers=headers,
            json=envelope,
        )

    response.raise_for_status()
    LOGGER.info(
        "Uploaded batch %d with %d events",
        batch_number,
        len(events),
    )


def main() -> None:
    """Run one finite synchronization execution."""

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    config = load_config()
    table_suffixes = calculate_table_suffixes(config)
    rows = query_bigquery(config, table_suffixes=table_suffixes)

    with httpx.Client(timeout=HTTP_TIMEOUT) as client:
        for batch_number, events in enumerate(
            transform_batches(rows, config.batch_size)
        ):
            upload_batch(
                config,
                batch_number,
                events,
                client=client,
                table_suffixes=table_suffixes,
            )


if __name__ == "__main__":
    main()
