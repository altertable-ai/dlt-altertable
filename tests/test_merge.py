from pathlib import Path
from typing import TYPE_CHECKING, Any

import dlt
import pytest
from dlt.common.destination.exceptions import (
    DestinationTerminalException,
    DestinationTransientException,
)
from dlt.common.exceptions import TerminalValueError
from dlt.common.schema.typing import TTableSchemaColumns
from dlt.extract import DltResource
from dlt.pipeline.exceptions import PipelineStepFailed

import dlt_altertable.api
from dlt_altertable import altertable_adapter, verify_load
from dlt_altertable.merge import stage_file
from tests.conftest import make_config

if TYPE_CHECKING:
    import duckdb


def test_staging_requires_a_file_path() -> None:
    with pytest.raises(TerminalValueError, match="Parquet file path"):
        stage_file(make_config(), [{"id": 1}], {"name": "deals", "columns": {}})


def deals(rows: list[dict[str, Any]], *, columns: TTableSchemaColumns | None = None) -> DltResource:
    return dlt.resource(
        rows,
        name="deals",
        write_disposition="merge",
        primary_key="id",
        max_table_nesting=3,
        columns=columns,
    )


@pytest.mark.ducklake
def test_nested_merge_moves_between_partitions_and_deletes_children(
    local_pipeline: dlt.Pipeline, connection: "duckdb.DuckDBPyConnection", tmp_path: Path
) -> None:
    def load(rows):
        return local_pipeline.run(
            altertable_adapter(
                deals(rows, columns={"deleted": {"hard_delete": True}}), partition="region"
            )
        )

    load(
        [
            {"id": 1, "region": "west", "deleted": False, "items": ["old"]},
            {"id": 2, "region": "north", "deleted": False, "items": ["keep"]},
        ]
    )
    load([{"id": 1, "region": "east", "deleted": False, "items": ["new"]}])

    assert connection.execute(
        "SELECT id, region FROM lakehouse.raw.deals ORDER BY id"
    ).fetchall() == [
        (1, "east"),
        (2, "north"),
    ]
    assert list((tmp_path / "data").rglob("region=east/*.parquet"))
    assert connection.execute(
        "SELECT value FROM lakehouse.raw.deals__items ORDER BY value"
    ).fetchall() == [("keep",), ("new",)]

    load([{"id": 1, "deleted": True}])

    assert connection.execute("SELECT id FROM lakehouse.raw.deals").fetchall() == [(2,)]
    assert connection.execute("SELECT value FROM lakehouse.raw.deals__items").fetchall() == [
        ("keep",)
    ]


@pytest.mark.ducklake
def test_nested_merge_upserts_flattened_properties_and_scalar_items(
    local_pipeline: dlt.Pipeline, connection: "duckdb.DuckDBPyConnection"
) -> None:
    def resource(rows):
        return dlt.resource(
            rows,
            name="mrg_deals",
            primary_key="id",
            write_disposition="merge",
            max_table_nesting=1,
        )

    rows = [{"id": 1, "properties": {"dealname": "d1"}, "items": ["A", "B"]}]
    local_pipeline.run(resource(rows))

    assert connection.execute(
        "SELECT id, properties__dealname FROM lakehouse.raw.mrg_deals"
    ).fetchall() == [(1, "d1")]
    children_query = (
        "SELECT p.id, c.value FROM lakehouse.raw.mrg_deals p "
        "JOIN lakehouse.raw.mrg_deals__items c ON c._dlt_parent_id = p._dlt_id "
        "ORDER BY c._dlt_list_idx"
    )
    assert connection.execute(children_query).fetchall() == [(1, "A"), (1, "B")]

    local_pipeline.run(resource([{"id": 1, "properties": {"dealname": "d2"}, "items": ["C"]}]))

    assert connection.execute(
        "SELECT id, properties__dealname FROM lakehouse.raw.mrg_deals"
    ).fetchall() == [(1, "d2")]
    assert connection.execute(children_query).fetchall() == [(1, "C")]

    local_pipeline.run(resource([{"id": 1, "properties": {"dealname": "d2"}, "items": []}]))

    assert connection.execute("SELECT count(*) FROM lakehouse.raw.mrg_deals").fetchone() == (1,)
    assert connection.execute("SELECT count(*) FROM lakehouse.raw.mrg_deals__items").fetchone() == (
        0,
    )


@pytest.mark.ducklake
def test_nested_merge_removes_missing_children_and_preserves_other_parents(
    local_pipeline: dlt.Pipeline, connection: "duckdb.DuckDBPyConnection"
) -> None:
    local_pipeline.run(
        deals(
            [
                {
                    "id": 1,
                    "properties": {"dealname": "Initial"},
                    "items": [{"sku": "A", "tags": ["x", "y"]}, {"sku": "B", "tags": ["z"]}],
                },
                {
                    "id": 2,
                    "properties": {"dealname": "Other"},
                    "items": [{"sku": "C", "tags": ["keep"]}],
                },
            ]
        )
    )

    local_pipeline.run(
        deals(
            [
                {
                    "id": 1,
                    "properties": {"dealname": "Updated"},
                    "items": [{"sku": "D", "tags": ["new"]}],
                }
            ]
        )
    )

    assert connection.execute(
        "SELECT id, properties__dealname FROM lakehouse.raw.deals ORDER BY id"
    ).fetchall() == [(1, "Updated"), (2, "Other")]
    assert connection.execute(
        "SELECT sku FROM lakehouse.raw.deals__items ORDER BY sku"
    ).fetchall() == [("C",), ("D",)]
    assert connection.execute(
        "SELECT value FROM lakehouse.raw.deals__items__tags ORDER BY value"
    ).fetchall() == [("keep",), ("new",)]
    assert connection.execute(
        "SELECT count(*) FROM lakehouse.raw.deals p JOIN lakehouse.raw.deals__items c "
        "ON c._dlt_parent_id = p._dlt_id"
    ).fetchone() == (2,)

    local_pipeline.run(deals([{"id": 1, "items": []}]))

    assert connection.execute(
        "SELECT properties__dealname FROM lakehouse.raw.deals WHERE id = 1"
    ).fetchone() == (None,)
    assert connection.execute("SELECT sku FROM lakehouse.raw.deals__items").fetchall() == [("C",)]
    assert connection.execute("SELECT value FROM lakehouse.raw.deals__items__tags").fetchall() == [
        ("keep",)
    ]


@pytest.mark.ducklake
@pytest.mark.parametrize(("live", "deleted"), [(False, True), (None, "2026-10-02")])
def test_hard_delete_removes_parent_and_children_without_inserting_unknown_tombstones(
    local_pipeline: dlt.Pipeline,
    connection: "duckdb.DuckDBPyConnection",
    live: bool | None,
    deleted: bool | str,
) -> None:
    columns: TTableSchemaColumns = {"deleted": {"hard_delete": True}}
    local_pipeline.run(
        deals(
            [
                {"id": 1, "deleted": live, "items": ["A"]},
                {"id": 2, "deleted": live, "items": ["B"]},
            ],
            columns=columns,
        )
    )

    local_pipeline.run(
        deals([{"id": 1, "deleted": deleted}, {"id": 99, "deleted": deleted}], columns=columns)
    )

    assert connection.execute("SELECT id FROM lakehouse.raw.deals").fetchall() == [(2,)]
    assert connection.execute("SELECT value FROM lakehouse.raw.deals__items").fetchall() == [("B",)]


@pytest.mark.ducklake
def test_hard_delete_uses_the_latest_cursor_across_files_and_existing_rows(
    local_pipeline: dlt.Pipeline,
    connection: "duckdb.DuckDBPyConnection",
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    columns: TTableSchemaColumns = {
        "deleted": {"hard_delete": True},
        "version": {"dedup_sort": "desc"},
    }
    monkeypatch.setenv("DATA_WRITER__FILE_MAX_ITEMS", "1")
    local_pipeline.run(deals([{"id": 1, "version": 10, "deleted": False}], columns=columns))

    local_pipeline.run(deals([{"id": 1, "version": 9, "deleted": True}], columns=columns))

    assert connection.execute("SELECT version FROM lakehouse.raw.deals").fetchall() == [(10,)]

    local_pipeline.run(
        deals(
            [{"id": 1, "version": 12, "deleted": True}, {"id": 1, "version": 11, "deleted": False}],
            columns=columns,
        )
    )

    assert connection.execute("SELECT count(*) FROM lakehouse.raw.deals").fetchone() == (0,)


@pytest.mark.ducklake
def test_flat_merge_chooses_the_latest_row_matching_the_source_filter(
    local_pipeline: dlt.Pipeline, connection: "duckdb.DuckDBPyConnection"
) -> None:
    columns: TTableSchemaColumns = {
        "deleted": {"hard_delete": True},
        "version": {"dedup_sort": "desc"},
    }
    local_pipeline.run(
        deals([{"id": 1, "version": 1, "region": "eu", "deleted": False}], columns=columns)
    )

    local_pipeline.run(
        deals(
            [
                {"id": 1, "version": 2, "region": "eu", "deleted": True},
                {"id": 1, "version": 3, "region": "us", "deleted": False},
                {"id": 2, "version": 2, "region": "eu", "deleted": False},
                {"id": 2, "version": 3, "region": "us", "deleted": True},
            ],
            columns=columns,
        ),
        write_disposition={"disposition": "merge", "source_filter": "deals.region = 'eu'"},
    )

    assert connection.execute("SELECT id, version FROM lakehouse.raw.deals").fetchall() == [(2, 2)]


@pytest.mark.ducklake
def test_a_filtered_hard_delete_merge_leaves_excluded_parents_and_children(
    connection: "duckdb.DuckDBPyConnection", local_pipeline: dlt.Pipeline
) -> None:
    def eu_deals(rows: list[dict[str, Any]]) -> DltResource:
        return dlt.resource(
            rows,
            name="deals",
            primary_key="id",
            max_table_nesting=1,
            columns={"deleted": {"hard_delete": True}},
            write_disposition={"disposition": "merge", "source_filter": "region = 'eu'"},
        )

    local_pipeline.run(
        eu_deals(
            [
                {"id": 1, "region": "eu", "deleted": False, "items": ["delete"]},
                {"id": 2, "region": "eu", "deleted": False, "items": ["keep"]},
                {"id": 3, "region": "eu", "deleted": False, "items": ["old"]},
            ]
        )
    )
    local_pipeline.run(
        eu_deals(
            [
                {"id": 1, "region": "eu", "deleted": True, "items": []},
                {"id": 2, "region": "us", "deleted": True, "items": ["ignored"]},
                {"id": 3, "region": "eu", "deleted": False, "items": ["new"]},
                {"id": 4, "region": "us", "deleted": False, "items": ["ignored"]},
            ]
        )
    )

    assert connection.execute("SELECT id FROM lakehouse.raw.deals ORDER BY id").fetchall() == [
        (2,),
        (3,),
    ]
    assert connection.execute(
        "SELECT value FROM lakehouse.raw.deals__items ORDER BY value"
    ).fetchall() == [("keep",), ("new",)]


@pytest.mark.ducklake
def test_nested_merge_does_not_apply_children_of_a_stale_parent(
    local_pipeline: dlt.Pipeline, connection: "duckdb.DuckDBPyConnection"
) -> None:
    columns: TTableSchemaColumns = {"version": {"dedup_sort": "desc"}}
    local_pipeline.run(deals([{"id": 1, "version": 10, "items": ["new"]}], columns=columns))

    local_pipeline.run(deals([{"id": 1, "version": 9, "items": ["old", "extra"]}], columns=columns))

    assert connection.execute("SELECT value FROM lakehouse.raw.deals__items").fetchall() == [
        ("new",)
    ]


@pytest.mark.ducklake
@pytest.mark.parametrize("overlapping_snapshot", [False, True])
def test_retry_does_not_republish_a_merge_that_commits_after_the_receipt_check(
    local_pipeline, connection, monkeypatch, overlapping_snapshot
):
    local_pipeline.run(deals([{"id": 1, "name": "old", "items": ["old"]}]))
    execute = dlt_altertable.api.execute_sql
    attempts = 0
    with connection.cursor() as pending:

        def delay_commit(config, statement):
            nonlocal attempts
            if not statement.startswith("BEGIN"):
                return execute(config, statement)
            attempts += 1
            if attempts == 1:
                pending.execute(statement.removesuffix("COMMIT;"))
                raise DestinationTransientException("original publication still running")
            with connection.cursor() as retry:
                if overlapping_snapshot:
                    retry.execute("BEGIN; SELECT * FROM lakehouse.raw._dlt_loads")
                    statement = statement.removeprefix("BEGIN TRANSACTION;")
                pending.execute("COMMIT")
                execute(
                    config,
                    "BEGIN; UPDATE lakehouse.raw.deals SET name = 'intervening'; "
                    "UPDATE lakehouse.raw.deals__items SET value = 'intervening'; COMMIT;",
                )
                return retry.execute(statement).fetchall()

        monkeypatch.setattr(dlt_altertable.api, "execute_sql", delay_commit)
        with pytest.raises(PipelineStepFailed, match="original publication still running"):
            local_pipeline.run(deals([{"id": 1, "name": "new", "items": ["new"]}]))
        assert connection.execute("SELECT name FROM lakehouse.raw.deals").fetchall() == [("old",)]
        assert connection.execute("SELECT value FROM lakehouse.raw.deals__items").fetchall() == [
            ("old",)
        ]

        local_pipeline.load()

    assert attempts == 2
    assert connection.execute(
        "SELECT p.name, c.value FROM lakehouse.raw.deals p "
        "JOIN lakehouse.raw.deals__items c ON c._dlt_parent_id = p._dlt_id"
    ).fetchall() == [("intervening", "intervening")]
    assert connection.execute("SELECT count(*) FROM lakehouse.raw._dlt_loads").fetchone() == (2,)
    assert (
        connection.execute(
            "SELECT schema_name FROM information_schema.schemata "
            "WHERE schema_name LIKE '%_dlt_staging_%'"
        ).fetchall()
        == []
    )


@pytest.mark.ducklake
@pytest.mark.parametrize("after_commit", [False, True])
def test_staged_merge_resumes_after_a_failed_commit_request(
    local_pipeline: dlt.Pipeline,
    connection: "duckdb.DuckDBPyConnection",
    monkeypatch: pytest.MonkeyPatch,
    after_commit: bool,
) -> None:
    local_pipeline.run(deals([{"id": 1, "items": ["old"]}]))
    execute = dlt_altertable.api.execute_sql

    def fail_merge(config, statement):
        if statement.startswith("BEGIN"):
            if after_commit:
                execute(config, statement)
            else:
                statement = statement.replace("COMMIT;", "SELECT error('injected'); COMMIT;")
                execute(config, statement)
            raise RuntimeError("lost commit response")
        return execute(config, statement)

    monkeypatch.setattr(dlt_altertable.api, "execute_sql", fail_merge)

    if after_commit:
        local_pipeline.run(deals([{"id": 1, "items": ["new"]}]))
    else:
        with pytest.raises(PipelineStepFailed):
            local_pipeline.run(deals([{"id": 1, "items": ["new"]}]))

    assert connection.execute("SELECT value FROM lakehouse.raw.deals__items").fetchall() == [
        ("new" if after_commit else "old",)
    ]

    monkeypatch.setattr(dlt_altertable.api, "execute_sql", execute)
    local_pipeline.load()

    assert connection.execute("SELECT value FROM lakehouse.raw.deals__items").fetchall() == [
        ("new",)
    ]
    assert connection.execute("SELECT count(*) FROM lakehouse.raw._dlt_loads").fetchone() == (2,)
    assert (
        connection.execute(
            "SELECT schema_name FROM information_schema.schemata "
            "WHERE schema_name LIKE '%_dlt_staging_%'"
        ).fetchall()
        == []
    )


@pytest.mark.ducklake
def test_fresh_pipeline_resumes_after_a_lost_upload_response(
    local_pipeline: dlt.Pipeline,
    connection: "duckdb.DuckDBPyConnection",
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    local_pipeline.run(deals([{"id": 1, "items": ["old"]}]))
    upload = dlt_altertable.api.post_parquet
    child_uploads: list[str] = []

    def lose_upload_response(config, endpoint, params, path, action):
        upload(config, endpoint, params, path, action)
        if action == "stage deals__items":
            child_uploads.append(params["table"])
            if len(child_uploads) == 1:
                raise DestinationTransientException("lost upload response")

    monkeypatch.setattr(dlt_altertable.api, "post_parquet", lose_upload_response)

    with pytest.raises(PipelineStepFailed):
        local_pipeline.run(deals([{"id": 1, "items": ["new", "second"]}]))

    assert connection.execute("SELECT value FROM lakehouse.raw.deals__items").fetchall() == [
        ("old",)
    ]

    resumed_pipeline = dlt.attach(
        pipeline_name=local_pipeline.pipeline_name,
        destination=local_pipeline.destination,
        pipelines_dir=local_pipeline.pipelines_dir,
    )
    resumed_pipeline.load()

    assert len(child_uploads) == 2
    assert child_uploads[0] == child_uploads[1]
    assert connection.execute("SELECT id FROM lakehouse.raw.deals").fetchall() == [(1,)]
    assert connection.execute(
        "SELECT value FROM lakehouse.raw.deals__items ORDER BY value"
    ).fetchall() == [("new",), ("second",)]
    assert connection.execute("SELECT count(*) FROM lakehouse.raw._dlt_loads").fetchone() == (2,)
    assert (
        connection.execute(
            "SELECT schema_name FROM information_schema.schemata "
            "WHERE schema_name LIKE '%_dlt_staging_%'"
        ).fetchall()
        == []
    )


@pytest.mark.ducklake
def test_failed_staging_upload_does_not_publish_a_partial_parent_chain(
    local_pipeline: dlt.Pipeline,
    connection: "duckdb.DuckDBPyConnection",
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    local_pipeline.run(deals([{"id": 1, "items": ["old"]}]))
    monkeypatch.setenv("LOAD__RAISE_ON_FAILED_JOBS", "false")
    upload = dlt_altertable.api.post_parquet

    def fail_children(config, endpoint, params, path, action):
        if action == "stage deals__items":
            raise DestinationTerminalException("injected child upload failure")
        return upload(config, endpoint, params, path, action)

    monkeypatch.setattr(dlt_altertable.api, "post_parquet", fail_children)

    with pytest.raises(PipelineStepFailed, match="incomplete staging"):
        local_pipeline.run(deals([{"id": 1, "items": ["new"]}]))

    assert connection.execute("SELECT value FROM lakehouse.raw.deals__items").fetchall() == [
        ("old",)
    ]
    assert connection.execute("SELECT count(*) FROM lakehouse.raw._dlt_loads").fetchone() == (1,)


@pytest.mark.ducklake
def test_nested_merge_rejects_ambiguous_duplicate_parent_snapshots(
    local_pipeline: dlt.Pipeline, connection: "duckdb.DuckDBPyConnection"
) -> None:
    local_pipeline.run(deals([{"id": 1, "items": ["old"]}]))

    with pytest.raises(PipelineStepFailed, match="one row per primary key"):
        local_pipeline.run(
            deals(
                [
                    {"id": 1, "region": "eu", "items": ["first"]},
                    {"id": 1, "region": "us", "items": ["second"]},
                ]
            ),
            write_disposition={"disposition": "merge", "source_filter": "region = 'eu'"},
        )

    assert connection.execute("SELECT value FROM lakehouse.raw.deals__items").fetchall() == [
        ("old",)
    ]


@pytest.mark.ducklake
def test_verify_load_handles_nested_rows_and_a_delete_only_load(
    local_pipeline: dlt.Pipeline,
) -> None:
    columns: TTableSchemaColumns = {"deleted": {"hard_delete": True}}
    local_pipeline.run(
        deals([{"id": 1, "deleted": False, "items": [{"tags": ["A"]}]}], columns=columns)
    )

    assert verify_load(local_pipeline) == []

    local_pipeline.run(deals([{"id": 1, "deleted": True}], columns=columns))

    assert verify_load(local_pipeline) == []


@pytest.mark.ducklake
def test_scd2_retires_changed_and_missing_records(
    local_pipeline: dlt.Pipeline, connection: "duckdb.DuckDBPyConnection"
) -> None:
    def contacts(rows: list[dict[str, Any]]) -> DltResource:
        return dlt.resource(
            rows, name="contacts", write_disposition={"disposition": "merge", "strategy": "scd2"}
        )

    local_pipeline.run(contacts([{"id": 1, "email": "a@old"}, {"id": 2, "email": "b"}]))
    local_pipeline.run(contacts([{"id": 1, "email": "a@new"}]))

    assert connection.execute(
        "SELECT id, email, _dlt_valid_to IS NULL FROM lakehouse.raw.contacts ORDER BY id, email"
    ).fetchall() == [(1, "a@new", True), (1, "a@old", False), (2, "b", False)]


@pytest.mark.ducklake
@pytest.mark.parametrize(
    "active_record_timestamp", [None, "9999-12-31"], ids=["null_marker", "custom_marker"]
)
def test_scd2_with_a_row_version_column_links_children_only_to_stored_versions(
    local_pipeline: dlt.Pipeline,
    connection: "duckdb.DuckDBPyConnection",
    active_record_timestamp: str | None,
) -> None:
    def contacts(rows: list[dict[str, Any]]) -> DltResource:
        return dlt.resource(
            rows,
            name="contacts",
            max_table_nesting=2,
            write_disposition={
                "disposition": "merge",
                "strategy": "scd2",
                "row_version_column_name": "version_hash",
                "active_record_timestamp": active_record_timestamp,
            },
        )

    def contact(id: int, email: str, version_hash: str, sku: str) -> dict[str, Any]:
        return {
            "id": id,
            "email": email,
            "version_hash": version_hash,
            "orders": [{"sku": sku, "notes": [f"{sku}-note"]}],
        }

    unchanged = contact(1, "a", "a1", "x")
    local_pipeline.run(contacts([unchanged, contact(2, "b", "b1", "y")]))
    local_pipeline.run(contacts([unchanged, contact(2, "b2", "b2", "z")]))

    assert connection.execute(
        "SELECT n.value, o.sku, c.email FROM lakehouse.raw.contacts__orders__notes AS n "
        "LEFT JOIN lakehouse.raw.contacts__orders AS o ON n._dlt_parent_id = o._dlt_id "
        "LEFT JOIN lakehouse.raw.contacts AS c ON o._dlt_parent_id = c._dlt_id ORDER BY n.value"
    ).fetchall() == [("x-note", "x", "a"), ("y-note", "y", "b"), ("z-note", "z", "b2")]


@pytest.mark.ducklake
def test_verify_load_accepts_scd2_history_and_replayed_loads(local_pipeline: dlt.Pipeline) -> None:
    def contacts(email: str, tag: str) -> DltResource:
        return dlt.resource(
            [{"id": 1, "email": email, "tags": [tag]}],
            name="contacts",
            max_table_nesting=1,
            primary_key="id",
            write_disposition={"disposition": "merge", "strategy": "scd2"},
        )

    local_pipeline.run(contacts("a@old", "x"))
    first_load_problems = verify_load(local_pipeline)
    local_pipeline.run(contacts("a@new", "y"))
    changed_record_problems = verify_load(local_pipeline)
    local_pipeline.run(contacts("a@new", "y"))

    assert first_load_problems == []
    assert changed_record_problems == []
    assert verify_load(local_pipeline) == []


@pytest.mark.ducklake
def test_delete_insert_merges_tables_whose_names_need_quoting(
    local_pipeline: dlt.Pipeline,
    connection: "duckdb.DuckDBPyConnection",
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("SCHEMA__NAMING", "direct")

    def order_items(tags: list[str]) -> DltResource:
        return dlt.resource(
            [{"id": 1, "tags": tags}],
            name="order-items",
            primary_key="id",
            max_table_nesting=1,
            write_disposition={"disposition": "merge", "strategy": "delete-insert"},
        )

    local_pipeline.run(order_items(["old"]))
    local_pipeline.run(order_items(["new"]))

    assert connection.execute('SELECT value FROM lakehouse.raw."order-items▶tags"').fetchall() == [
        ("new",)
    ]


@pytest.mark.ducklake
def test_delete_insert_replaces_only_the_loaded_merge_key_partitions(
    local_pipeline: dlt.Pipeline, connection: "duckdb.DuckDBPyConnection"
) -> None:
    def events(rows: list[dict[str, Any]]) -> DltResource:
        return dlt.resource(
            rows,
            name="events",
            write_disposition={"disposition": "merge", "strategy": "delete-insert"},
            merge_key="day",
            max_table_nesting=1,
        )

    local_pipeline.run(
        events(
            [
                {"day": 1, "kind": "old", "tags": ["a"]},
                {"day": 2, "kind": "kept", "tags": ["b"]},
            ]
        )
    )
    local_pipeline.run(events([{"day": 1, "kind": "new", "tags": ["c"]}]))

    assert connection.execute(
        "SELECT day, kind FROM lakehouse.raw.events ORDER BY day"
    ).fetchall() == [(1, "new"), (2, "kept")]
    assert connection.execute(
        "SELECT value FROM lakehouse.raw.events__tags ORDER BY value"
    ).fetchall() == [("b",), ("c",)]
