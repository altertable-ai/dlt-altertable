from pathlib import Path
from typing import TYPE_CHECKING

import dlt
import pyarrow as pa
import pytest
from dlt.common.destination.exceptions import (
    DestinationTerminalException,
    DestinationTransientException,
)
from dlt.pipeline.exceptions import PipelineStepFailed

import dlt_altertable.api
from dlt_altertable import altertable, altertable_adapter
from dlt_altertable.configuration import AltertableClientConfiguration
from dlt_altertable.job_client import AltertableJobClient
from tests.conftest import DESTINATION_OPTIONS, FakeResponse

if TYPE_CHECKING:
    import duckdb


@pytest.fixture
def pipeline(tmp_path):
    return dlt.pipeline(
        pipeline_name="state_restore",
        destination=altertable(**DESTINATION_OPTIONS),
        pipelines_dir=str(tmp_path),
    )


@pytest.mark.parametrize(
    ("hints", "message"),
    [
        ({"primary_key": None}, "merge without a primary_key"),
        (
            {"write_disposition": {"disposition": "merge", "strategy": "insert-only"}},
            "`insert-only` merge strategy not supported",
        ),
        ({"merge_key": "value"}, "merge_key"),
        (
            {
                "write_disposition": {"disposition": "merge", "strategy": "scd2"},
                "columns": {"deleted": {"hard_delete": True}},
            },
            "scd2 does not apply the hard_delete column hint",
        ),
        (
            {"columns": {"deleted": {"hard_delete": True}, "value": {"hard_delete": True}}},
            'multiple "hard_delete"',
        ),
        ({"columns": {"value": {"dedup_sort": "asc"}}}, "dedup_sort 'asc'"),
        ({"columns": {"id": {"nullable": True}}}, "primary_key columns must be non-nullable"),
        ({"primary_key": "id,part"}, "contain a comma"),
        ({"columns": {"id,part": {"dedup_sort": "desc"}}}, "contain a comma"),
        (
            {"write_disposition": "append", "columns": {"value": {"data_type": "wei"}}},
            "has type wei",
        ),
        (
            {"write_disposition": "replace", "columns": {"value": {"data_type": "wei"}}},
            "has type wei",
        ),
        (
            {"columns": {"value": {"data_type": "decimal", "precision": 39, "scale": 0}}},
            "invalid decimal precision or scale",
        ),
        (
            {"write_disposition": {"disposition": "merge", "source_filter": "value > 0"}},
            "source_filter",
        ),
        (
            {"write_disposition": {"disposition": "merge", "skip_unchanged_rows": True}},
            "skip_unchanged_rows",
        ),
    ],
    ids=[
        "missing_primary_key",
        "insert_only",
        "merge_key",
        "scd2_hard_delete",
        "multiple_hard_delete_hints",
        "ascending_dedup_sort",
        "nullable_primary_key",
        "comma_primary_key",
        "comma_cursor",
        "wei_append",
        "wei_replace",
        "decimal_precision",
        "source_filter",
        "skip_unchanged_rows",
    ],
)
def test_invalid_table_stops_the_load_before_any_table_is_written(server, pipeline, hints, message):
    options = {"write_disposition": "merge", "primary_key": "id"} | hints
    invalid = dlt.resource(
        [{"id": 1, "value": 1, "deleted": False, "id,part": 1}],
        name="invalid",
        **options,
    )
    valid = dlt.resource([{"id": 1}], name="valid")

    with pytest.raises(PipelineStepFailed, match=message):
        pipeline.run([valid, invalid])

    assert server.uploads == []
    assert all(statement.startswith("SELECT") for statement in server.statements)


@pytest.mark.parametrize(
    "options", [{}, {"dry_run": True}, {"dry_run": "false"}, {"dry_run": None}, {"dry_run": 0}]
)
def test_drop_storage_previews_sql_without_sending_requests(server, pipeline, options):
    with pipeline.destination_client() as client:
        with pytest.warns(UserWarning, match="not executed") as warnings:
            client.drop_storage(**options)

    message = str(warnings[0].message)
    assert 'DROP SCHEMA IF EXISTS "lakehouse"."raw" CASCADE' in message
    assert "dry_run=False" in message
    assert server.statements == []


def test_drop_storage_executes_only_when_explicitly_requested(server, pipeline, monkeypatch):
    monkeypatch.setenv("ALTERTABLE_SCHEMA", "raw.schema")
    pipeline.destination.config_params.update(catalog='lake"house')
    with pipeline.destination_client() as client:
        client.drop_storage(dry_run=False)

    assert server.statements == ['DROP SCHEMA IF EXISTS "lake""house"."raw.schema" CASCADE']


@pytest.mark.parametrize("delete_schema", [True, False])
def test_drop_tables_requires_explicit_opt_in_before_any_query(server, pipeline, delete_schema):
    with pipeline.destination_client() as client:
        with pytest.raises(DestinationTerminalException, match="allow_destructive_refresh=True"):
            client.drop_tables("events", delete_schema=delete_schema)

    assert server.statements == []


def test_drop_tables_accepts_the_destination_opt_in(server, tmp_path):
    pipeline = dlt.pipeline(
        pipeline_name="refresh",
        destination=altertable(**DESTINATION_OPTIONS, allow_destructive_refresh=True),
        pipelines_dir=str(tmp_path),
    )

    client = pipeline.destination_client()
    assert isinstance(client, AltertableJobClient)
    client.drop_tables('event"names', delete_schema=False)

    assert server.statements == ['DROP TABLE IF EXISTS "lakehouse"."raw"."event""names"']


def test_truncating_tables_requires_explicit_opt_in_before_any_query(server, pipeline):
    with pipeline.destination_client() as client:
        with pytest.raises(DestinationTerminalException, match="allow_destructive_refresh=True"):
            client.initialize_storage(truncate_tables=["events"])

    assert server.statements == []


@pytest.mark.ducklake
def test_drop_data_refresh_preserves_schema_and_unselected_tables(local_pipeline, connection):
    local_pipeline.destination.config_params["allow_destructive_refresh"] = True
    local_pipeline.run(
        [
            dlt.resource(
                [{"id": 1, "label": "old", "items": ["old"]}],
                name="events",
                max_table_nesting=1,
            ),
            dlt.resource([{"id": 7}], name="untouched"),
        ]
    )

    local_pipeline.run(
        dlt.resource([{"id": 2, "items": ["new"]}], name="events", max_table_nesting=1),
        refresh="drop_data",
    )

    assert connection.execute("SELECT id, label FROM lakehouse.raw.events").fetchall() == [
        (2, None)
    ]
    assert connection.execute("SELECT value FROM lakehouse.raw.events__items").fetchall() == [
        ("new",)
    ]
    assert connection.execute("SELECT id FROM lakehouse.raw.untouched").fetchall() == [(7,)]

    local_pipeline.run([{"id": 3}], table_name="events")

    assert connection.execute("SELECT id FROM lakehouse.raw.events ORDER BY id").fetchall() == [
        (2,),
        (3,),
    ]


@pytest.mark.ducklake
def test_drop_data_refresh_clears_children_without_new_child_rows(
    local_pipeline: dlt.Pipeline, connection: "duckdb.DuckDBPyConnection"
) -> None:
    local_pipeline.destination.config_params["allow_destructive_refresh"] = True
    local_pipeline.run(
        dlt.resource([{"id": 1, "items": ["old"]}], name="events", max_table_nesting=1)
    )

    local_pipeline.run(
        dlt.resource([{"id": 2, "items": []}], name="events", max_table_nesting=1),
        refresh="drop_data",
    )

    assert connection.execute("SELECT id FROM lakehouse.raw.events").fetchall() == [(2,)]
    assert connection.execute("SELECT value FROM lakehouse.raw.events__items").fetchall() == []


@pytest.mark.ducklake
def test_drop_data_refresh_resumes_without_truncating_completed_uploads(
    local_pipeline: dlt.Pipeline,
    connection: "duckdb.DuckDBPyConnection",
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    local_pipeline.destination.config_params["allow_destructive_refresh"] = True
    local_pipeline.run([{"id": 1}], table_name="events")
    monkeypatch.setenv("NORMALIZE__DATA_WRITER__FILE_MAX_ITEMS", "1")
    execute = dlt_altertable.api.execute_sql
    upload = dlt_altertable.api.post_parquet
    delete_count = 0
    completed_uploads = 0

    def count_deletes(config: AltertableClientConfiguration, statement: str) -> list[list]:
        nonlocal delete_count
        if statement == 'DELETE FROM "lakehouse"."raw"."events"':
            delete_count += 1
        return execute(config, statement)

    def fail_after_first_upload(
        config: AltertableClientConfiguration,
        endpoint: str,
        params: dict[str, str],
        path: str,
        action: str,
    ) -> None:
        nonlocal completed_uploads
        if params["table"] == "events" and completed_uploads:
            raise DestinationTransientException("injected upload failure")
        upload(config, endpoint, params, path, action)
        if params["table"] == "events":
            completed_uploads += 1

    monkeypatch.setattr(dlt_altertable.api, "execute_sql", count_deletes)
    monkeypatch.setattr(dlt_altertable.api, "post_parquet", fail_after_first_upload)

    with pytest.raises(PipelineStepFailed, match="injected upload failure"):
        local_pipeline.run([{"id": 2}, {"id": 3}], table_name="events", refresh="drop_data")

    partial_rows = connection.execute("SELECT id FROM lakehouse.raw.events").fetchall()
    assert len(partial_rows) == 1
    assert partial_rows[0][0] in (2, 3)
    assert delete_count == 1

    monkeypatch.setattr(dlt_altertable.api, "post_parquet", upload)
    resumed_pipeline = dlt.attach(
        pipeline_name=local_pipeline.pipeline_name,
        pipelines_dir=local_pipeline.pipelines_dir,
        destination=local_pipeline.destination,
    )
    resumed_pipeline.load()

    assert connection.execute("SELECT id FROM lakehouse.raw.events ORDER BY id").fetchall() == [
        (2,),
        (3,),
    ]
    assert delete_count == 1


@pytest.mark.ducklake
def test_drop_data_refresh_rejects_schema_changes_before_publishing_them(local_pipeline):
    local_pipeline.run([{"id": 1}], table_name="events")
    old_schema_hash = local_pipeline.default_schema.stored_version_hash

    with pytest.raises(PipelineStepFailed, match="allow_destructive_refresh=True"):
        local_pipeline.run(
            [{"id": 2, "new_column": "new"}], table_name="events", refresh="drop_data"
        )

    with local_pipeline.destination_client() as client:
        assert client.get_stored_schema().version_hash == old_schema_hash


@pytest.mark.ducklake
def test_drop_data_refresh_recreates_missing_destination_tables(local_pipeline, connection):
    local_pipeline.destination.config_params["allow_destructive_refresh"] = True
    local_pipeline.run([{"id": 1}], table_name="events")
    connection.execute("DROP TABLE lakehouse.raw.events")

    local_pipeline.run([{"id": 2}], table_name="events", refresh="drop_data")

    assert connection.execute("SELECT id FROM lakehouse.raw.events").fetchall() == [(2,)]


@pytest.mark.ducklake
def test_an_unchanged_schema_is_confirmed_in_one_request(local_pipeline, monkeypatch):
    local_pipeline.run([{"id": 1}], table_name="events")
    execute = dlt_altertable.api.execute_sql
    statements = []

    def record(config, statement):
        statements.append(statement)
        return execute(config, statement)

    monkeypatch.setattr(dlt_altertable.api, "execute_sql", record)

    with local_pipeline.destination_client() as client:
        client.update_stored_schema()

    assert statements == [
        'SELECT 1 FROM "lakehouse"."raw"."_dlt_version" '
        f"WHERE version_hash = E'{local_pipeline.default_schema.stored_version_hash}'"
    ]


@pytest.mark.parametrize("unauthenticated", [False, True], ids=["stream-error", "authentication"])
def test_state_lookup_errors_preserve_local_state(server, pipeline, unauthenticated):
    pipeline.run([{"id": 1}], table_name="events")
    state = pipeline.state
    server.unauthenticated = unauthenticated
    server.query_error = "query failed"
    message = "Invalid credentials" if unauthenticated else "query failed"

    with pytest.raises(PipelineStepFailed) as failure:
        pipeline.sync_destination()

    assert message in str(failure.value)
    assert pipeline.state == state


@pytest.mark.parametrize(
    "payload",
    [
        pytest.param("", id="empty-response"),
        pytest.param("{}\n[1]", id="invalid-column-headers"),
        pytest.param('{}\n[]\n{"error": {}}', id="invalid-error-frame"),
        pytest.param('{"error": "query failed"}\n[]', id="missing-metadata"),
        pytest.param('{}\n[]\n{"error": "query failed"}\n[1]', id="rows-after-error"),
    ],
)
def test_malformed_state_response_is_not_empty_storage(server, monkeypatch, pipeline, payload):
    pipeline.run([{"id": 1}], table_name="events")
    state = pipeline.state
    monkeypatch.setattr(
        dlt_altertable.api.session, "post", lambda *args, **kwargs: FakeResponse(200, payload)
    )

    with pytest.raises(PipelineStepFailed, match="Malformed query response"):
        pipeline.sync_destination()
    assert pipeline.state == state


def replaced_deals(rows):
    return dlt.resource(rows, name="deals", write_disposition="replace", max_table_nesting=1)


def deal_ids_and_items(connection: "duckdb.DuckDBPyConnection") -> tuple[list, list]:
    return (
        connection.execute("SELECT id FROM lakehouse.raw.deals ORDER BY id").fetchall(),
        connection.execute("SELECT value FROM lakehouse.raw.deals__items").fetchall(),
    )


@pytest.mark.ducklake
def test_a_failed_replace_keeps_the_previous_tables_until_its_resume_commits(
    local_pipeline: dlt.Pipeline,
    connection: "duckdb.DuckDBPyConnection",
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    local_pipeline.run(replaced_deals([{"id": 1, "items": ["old"]}]))
    monkeypatch.setenv("NORMALIZE__DATA_WRITER__FILE_MAX_ITEMS", "1")
    upload = dlt_altertable.api.post_parquet
    uploads = 0

    def fail_the_second_upload(config, endpoint, params, path, action):
        nonlocal uploads
        uploads += 1
        if uploads == 2:
            raise DestinationTransientException("injected upload failure")
        upload(config, endpoint, params, path, action)

    monkeypatch.setattr(dlt_altertable.api, "post_parquet", fail_the_second_upload)

    with pytest.raises(PipelineStepFailed):
        local_pipeline.run(replaced_deals([{"id": 10, "items": ["new"]}, {"id": 20, "items": []}]))

    assert deal_ids_and_items(connection) == ([(1,)], [("old",)])

    local_pipeline.load()

    assert deal_ids_and_items(connection) == ([(10,), (20,)], [("new",)])


@pytest.mark.ducklake
def test_a_partitioned_replace_writes_partitioned_files(
    local_pipeline: dlt.Pipeline, tmp_path: Path
) -> None:
    local_pipeline.run(altertable_adapter(replaced_deals([{"id": 1, "items": []}]), partition="id"))

    assert list((tmp_path / "data").rglob("id=1/*.parquet"))


@pytest.mark.ducklake
def test_an_empty_replace_clears_the_table_and_its_children(
    local_pipeline: dlt.Pipeline, connection: "duckdb.DuckDBPyConnection"
) -> None:
    local_pipeline.run(replaced_deals([{"id": 1, "items": ["old"]}]))

    local_pipeline.run(replaced_deals([]))

    assert deal_ids_and_items(connection) == ([], [])


@pytest.mark.ducklake
def test_nested_arrow_values_are_stored_as_json(
    local_pipeline: dlt.Pipeline, connection: "duckdb.DuckDBPyConnection"
) -> None:
    rows = pa.table({"id": [1], "tags": [["a", "b"]], "owner": [{"name": "Ada"}]})

    local_pipeline.run(dlt.resource([rows], name="deals", write_disposition="replace"))

    assert connection.execute("SELECT tags, owner FROM lakehouse.raw.deals").fetchall() == [
        ('["a","b"]', '{"name":"Ada"}')
    ]
