"""Focused unit tests for the GA4 BigQuery connector."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from types import SimpleNamespace

import httpx
import pytest

import connector
from connector import Config


REQUIRED_ENVIRONMENT = {
    "BIGQUERY_PROJECT_ID": "test-project",
    "GA4_DATASET_ID": "analytics_123456",
    "GA4_TIME_ZONE": "America/Chicago",
    "AVENLIGHT_INGESTION_URL": "https://api.example.test/ingestion",
    "AVENLIGHT_API_TOKEN": "secret-token",
}


@pytest.fixture
def config() -> Config:
    return Config(
        bigquery_project_id="test-project",
        ga4_dataset_id="analytics_123456",
        ga4_time_zone="America/Chicago",
        avenlight_ingestion_url="https://api.example.test/ingestion",
        avenlight_api_token="secret-token",
    )


def make_row(page_hit_number: int = 1) -> dict[str, object]:
    return {
        "page_hit_number_by_session": page_hit_number,
        "visitor_id": "visitor-1",
        "visit_id": "visit-1",
        "client_id": "client-1",
        "visit_start_time": datetime(
            2026,
            7,
            23,
            14,
            30,
            tzinfo=timezone.utc,
        ),
        "channel_grouping": None,
        "ga_page_path": "/pricing",
        "duration": 1250,
        "form_submission": True,
        "num_of_sub_in_session": 1,
        "session_id": "visitor-1.1234",
    }


def set_required_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    for name, value in REQUIRED_ENVIRONMENT.items():
        monkeypatch.setenv(name, value)
    monkeypatch.delenv("SYNC_DAYS", raising=False)
    monkeypatch.delenv("BATCH_SIZE", raising=False)
    monkeypatch.delenv("CONVERSION_EVENTS", raising=False)


def test_load_config_rejects_missing_required_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    set_required_environment(monkeypatch)
    monkeypatch.delenv("GA4_DATASET_ID")

    with pytest.raises(
        ValueError,
        match="Missing required environment variable: GA4_DATASET_ID",
    ):
        connector.load_config()


def test_load_config_parses_optional_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    set_required_environment(monkeypatch)
    monkeypatch.setenv("SYNC_DAYS", "7")
    monkeypatch.setenv("BATCH_SIZE", "250")
    monkeypatch.setenv("CONVERSION_EVENTS", "generate_lead, purchase,signup")

    loaded = connector.load_config()

    assert loaded.sync_days == 7
    assert loaded.batch_size == 250
    assert loaded.conversion_events == (
        "generate_lead",
        "purchase",
        "signup",
    )


@pytest.mark.parametrize(
    ("name", "value", "message"),
    [
        (
            "BIGQUERY_PROJECT_ID",
            "project` UNION ALL",
            "BIGQUERY_PROJECT_ID contains invalid characters",
        ),
        (
            "GA4_DATASET_ID",
            "analytics-123",
            "GA4_DATASET_ID contains invalid characters",
        ),
        ("SYNC_DAYS", "0", "SYNC_DAYS must be a positive integer"),
        ("BATCH_SIZE", "many", "BATCH_SIZE must be a positive integer"),
    ],
)
def test_load_config_rejects_invalid_values(
    monkeypatch: pytest.MonkeyPatch,
    name: str,
    value: str,
    message: str,
) -> None:
    set_required_environment(monkeypatch)
    monkeypatch.setenv(name, value)

    with pytest.raises(ValueError, match=message):
        connector.load_config()


def test_calculate_table_suffixes_uses_ga4_calendar_days(
    config: Config,
) -> None:
    now = datetime(2026, 7, 27, 4, 30, tzinfo=timezone.utc)

    assert connector.calculate_table_suffixes(config, now=now) == (
        "20260722",
        "20260725",
    )


def test_transform_row_serializes_bigquery_values() -> None:
    row = make_row()

    transformed = connector.transform_row(row)

    assert transformed == {
        **row,
        "visit_start_time": "2026-07-23T14:30:00.000000Z",
    }
    assert transformed["form_submission"] is True
    assert transformed["duration"] == 1250
    assert transformed["channel_grouping"] is None


@pytest.mark.parametrize("missing_field", ["session_id", "ga_page_path"])
def test_transform_row_rejects_missing_path_fields(missing_field: str) -> None:
    row = make_row()
    row.pop(missing_field)

    with pytest.raises(
        ValueError,
        match=f"Missing required field: {missing_field}",
    ):
        connector.transform_row(row)


@pytest.mark.parametrize(
    ("row_count", "batch_size", "batch_lengths"),
    [
        (0, 3, []),
        (1, 3, [1]),
        (2, 2, [2]),
        (3, 2, [2, 1]),
    ],
)
def test_transform_batches_obeys_exact_boundaries(
    row_count: int,
    batch_size: int,
    batch_lengths: list[int],
) -> None:
    rows = (make_row(index + 1) for index in range(row_count))

    batches = list(connector.transform_batches(rows, batch_size))

    assert [len(batch) for batch in batches] == batch_lengths


def test_query_bigquery_binds_parameters_and_streams_results(
    monkeypatch: pytest.MonkeyPatch,
    config: Config,
) -> None:
    captured: dict[str, object] = {}
    expected_rows = [{"session_id": "visitor-1.1234"}]

    class FakeParameter:
        def __init__(self, *values: object) -> None:
            self.values = values

    class FakeJobConfig:
        def __init__(self, *, query_parameters: list[object]) -> None:
            self.query_parameters = query_parameters

    class FakeClient:
        def __init__(self, *, project: str) -> None:
            captured["project"] = project

        def query(self, sql: str, *, job_config: object) -> object:
            captured["sql"] = sql
            captured["job_config"] = job_config
            return SimpleNamespace(result=lambda: iter(expected_rows))

    fake_bigquery = SimpleNamespace(
        ScalarQueryParameter=FakeParameter,
        ArrayQueryParameter=FakeParameter,
        QueryJobConfig=FakeJobConfig,
        Client=FakeClient,
    )
    monkeypatch.setattr(connector, "bigquery", fake_bigquery)

    rows = list(
        connector.query_bigquery(
            config,
            table_suffixes=("20260720", "20260723"),
        )
    )

    assert rows == expected_rows
    assert captured["project"] == "test-project"
    sql = captured["sql"]
    assert isinstance(sql, str)
    assert "`test-project.analytics_123456.events_*`" in sql
    assert "{{ project_id }}" not in sql
    job_config = captured["job_config"]
    assert isinstance(job_config, FakeJobConfig)
    assert [
        parameter.values for parameter in job_config.query_parameters
    ] == [
        ("start_suffix", "STRING", "20260720"),
        ("end_suffix", "STRING", "20260723"),
        (
            "conversion_events",
            "STRING",
            ["generate_lead", "purchase"],
        ),
    ]


def test_upload_batch_sends_exact_authenticated_envelope(
    config: Config,
) -> None:
    captured: dict[str, object] = {}
    events = [connector.transform_row(make_row())]
    sync_window = {
        "start_suffix": "20260720",
        "end_suffix": "20260723",
    }
    expected_material = {
        "bigquery_project_id": "test-project",
        "ga4_dataset_id": "analytics_123456",
        "source": "ga4_bigquery",
        "sync_window": sync_window,
        "batch_number": 7,
        "events": events,
    }
    expected_idempotency_key = hashlib.sha256(
        json.dumps(
            expected_material,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
    ).hexdigest()

    def handle_request(request: httpx.Request) -> httpx.Response:
        captured["authorization"] = request.headers["Authorization"]
        captured["payload"] = json.loads(request.content)
        return httpx.Response(202)

    transport = httpx.MockTransport(handle_request)
    with httpx.Client(transport=transport) as client:
        connector.upload_batch(
            config,
            7,
            events,
            client=client,
            table_suffixes=("20260720", "20260723"),
        )

    assert captured["authorization"] == "Bearer secret-token"
    assert captured["payload"] == {
        "source": "ga4_bigquery",
        "sync_window": sync_window,
        "batch_number": 7,
        "events": events,
        "idempotency_key": expected_idempotency_key,
    }


def test_upload_batch_propagates_api_errors(config: Config) -> None:
    transport = httpx.MockTransport(
        lambda request: httpx.Response(503, request=request)
    )

    with httpx.Client(transport=transport) as client:
        with pytest.raises(httpx.HTTPStatusError):
            connector.upload_batch(
                config,
                0,
                [connector.transform_row(make_row())],
                client=client,
                table_suffixes=("20260720", "20260723"),
            )
