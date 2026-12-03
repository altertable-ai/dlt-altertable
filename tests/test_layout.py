import json
from datetime import UTC, datetime

import dlt
import pytest
from dlt.common.exceptions import TerminalValueError
from dlt.destinations.exceptions import DatabaseTransientException

from dlt_altertable import altertable_partition
from dlt_altertable.table_schema import create_or_evolve_table
from tests.conftest import (
    DESTINATION_OPTIONS,
    FakeServer,
    make_config,
)


def events_table():
    return {
        "name": "events",
        "columns": {
            "event time": {"name": "event time", "data_type": "timestamp"},
            "category": {"name": "category", "data_type": "text"},
            "score": {"name": "score", "data_type": "bigint"},
        },
    }


@pytest.mark.ducklake
def test_unchanged_partition_hints_do_not_create_snapshots(connection, local_api):
    table = events_table()
    table["columns"]["category"]["partition"] = True
    config = make_config()
    create_or_evolve_table(config, table)
    snapshot_count = connection.execute("SELECT count(*) FROM lakehouse.snapshots()").fetchone()

    for _ in range(3):
        create_or_evolve_table(config, table)

    assert (
        connection.execute("SELECT count(*) FROM lakehouse.snapshots()").fetchone()
        == snapshot_count
    )
    table["x-altertable-partition"] = []
    create_or_evolve_table(config, table)
    cleared_count = connection.execute("SELECT count(*) FROM lakehouse.snapshots()").fetchone()
    create_or_evolve_table(config, table)
    assert (
        connection.execute("SELECT count(*) FROM lakehouse.snapshots()").fetchone() == cleared_count
    )


@pytest.mark.ducklake
def test_unchanged_sort_hints_do_not_create_snapshots(connection, local_api):
    table = events_table()
    table["x-altertable-sort"] = [{"column": "score", "direction": "desc"}]
    config = make_config()
    create_or_evolve_table(config, table)
    snapshot_count = connection.execute("SELECT count(*) FROM lakehouse.snapshots()").fetchone()

    for _ in range(3):
        create_or_evolve_table(config, table)

    assert (
        connection.execute("SELECT count(*) FROM lakehouse.snapshots()").fetchone()
        == snapshot_count
    )


@pytest.mark.ducklake
def test_a_sort_lost_in_transit_is_applied_when_the_table_is_created_again(
    connection, local_api, monkeypatch
):
    import dlt_altertable.api

    table = events_table()
    table["x-altertable-sort"] = [{"column": "score", "direction": "desc"}]
    config = make_config()
    execute = dlt_altertable.api.execute_sql

    def lose_sort_requests(config, statement):
        if "SET SORTED BY" in statement:
            raise DatabaseTransientException(ConnectionError("connection reset"))
        return execute(config, statement)

    monkeypatch.setattr(dlt_altertable.api, "execute_sql", lose_sort_requests)
    with pytest.raises(DatabaseTransientException):
        create_or_evolve_table(config, table)
    monkeypatch.setattr(dlt_altertable.api, "execute_sql", execute)
    create_or_evolve_table(config, table)
    connection.execute("INSERT INTO lakehouse.raw.events (score) VALUES (2), (3), (1)")

    assert connection.execute("SELECT score FROM lakehouse.raw.events").fetchall() == [
        (3,),
        (2,),
        (1,),
    ]


def test_standard_hints_apply_before_upload_and_change_on_existing_tables(server: FakeServer):
    table = events_table()
    table["columns"]["category"]["partition"] = True
    create_or_evolve_table(make_config(), table)
    assert server.alters == [
        'ALTER TABLE "lakehouse"."raw"."events" SET PARTITIONED BY ("category")',
    ]
    server.existing_columns = list(table["columns"])
    table["columns"]["category"]["partition"] = False
    create_or_evolve_table(make_config(), table)
    assert server.alters[-1:] == [
        'ALTER TABLE "lakehouse"."raw"."events" RESET PARTITIONED BY',
    ]


def test_adapter_preserves_order_and_serializable_hints():
    from dlt_altertable import altertable_adapter
    from dlt_altertable.layout import partition_expressions, sort_expressions

    resource = altertable_adapter(
        dlt.resource([], name="events", columns=events_table()["columns"]),
        partition=[
            altertable_partition.year("event time"),
            altertable_partition.month("event time"),
            altertable_partition.bucket(8, "category"),
        ],
        sort=["score", {"column": "category", "direction": "desc"}],
    )
    table = json.loads(json.dumps(resource.compute_table_schema()))
    assert partition_expressions(table) == [
        'year("event time")',
        'month("event time")',
        'bucket(8, "category")',
    ]
    assert sort_expressions(table) == ['"score" ASC', '"category" DESC']


@pytest.mark.parametrize(
    "partition",
    [
        altertable_partition.truncate(4, "category"),
        altertable_partition.bucket(0, "category"),
        altertable_partition.year("event time", partition_field_name="year"),
        {"column": "category"},
    ],
)
def test_adapter_rejects_unsupported_partition_specs_as_value_errors(partition):
    from dlt_altertable import altertable_adapter

    with pytest.raises(ValueError):
        altertable_adapter([], partition=partition)


@pytest.mark.parametrize(
    ("hint", "keys"),
    [
        ("x-altertable-partition", ["missing"]),
        ("x-altertable-partition", [""]),
        ("x-altertable-partition", ["category\x00"]),
        ("x-altertable-partition", [{"column": "category", "transform": "year"}]),
        ("x-altertable-partition", [{"column": "score", "transform": "hour"}]),
        ("x-altertable-partition", [{"column": "score", "transform": "evil();"}]),
        ("x-altertable-partition", [{"column": "score", "transform": "bucket", "buckets": 0}]),
        ("x-altertable-partition", [{"column": "score", "transform": "bucket", "buckets": True}]),
        ("x-altertable-partition", [{"column": "score", "buckets": 4}]),
        ("x-altertable-partition", ["score", "score"]),
        ("x-altertable-sort", [{"column": "score", "direction": "desc; DROP TABLE events"}]),
        ("x-altertable-sort", [{"column": "score", "nulls": "first"}]),
        ("x-altertable-sort", [42]),
        ("x-altertable-sort", ["missing"]),
    ],
)
def test_invalid_layout_fails_before_any_query(server: FakeServer, hint, keys):
    table = events_table()
    table[hint] = keys
    with pytest.raises(TerminalValueError):
        create_or_evolve_table(make_config(), table)
    assert server.statements == []


def test_unhinted_layout_is_preserved_and_explicit_empty_adapter_resets():
    from dlt_altertable import altertable_adapter
    from dlt_altertable.layout import partition_expressions

    assert partition_expressions(events_table()) is None
    resource = altertable_adapter([], partition=[])
    assert partition_expressions(resource.compute_table_schema()) == []


def test_identifiers_are_quoted_as_identifiers():
    from dlt_altertable.layout import partition_expressions

    table = events_table()
    name = 'score"); DELETE FROM events; --'
    table["columns"][name] = {"name": name, "data_type": "bigint", "partition": True}
    assert partition_expressions(table) == ['"score""); DELETE FROM events; --"']


@pytest.mark.ducklake
@pytest.mark.parametrize(
    ("naming_convention", "column_name"),
    [("direct", 'event"time'), ("snake_case", "eventTime")],
)
def test_native_layout_uses_normalized_adapter_references(
    tmp_path, monkeypatch, naming_convention, column_name, connection, local_api
):
    from dlt_altertable import altertable, altertable_adapter

    monkeypatch.setenv("SCHEMA__NAMING", naming_convention)

    pipeline = dlt.pipeline(
        pipeline_name="normalized_layout",
        destination=altertable(**DESTINATION_OPTIONS),
        dataset_name="raw",
        pipelines_dir=str(tmp_path / "pipelines"),
    )
    resource = altertable_adapter(
        dlt.resource(
            [{column_name: datetime(2026, 1, day, tzinfo=UTC)} for day in (1, 3)], name="events"
        ),
        partition=altertable_partition.year(column_name),
    )

    pipeline.run(resource)

    partition_file = next((tmp_path / "data").rglob("*year=2026/*.parquet"))
    assert connection.execute(
        'SELECT day("event_time") FROM read_parquet(?) ORDER BY 1', [str(partition_file)]
    ).fetchall() == [(1,), (3,)]


@pytest.mark.ducklake
def test_adapter_sort_orders_rows_of_new_tables_by_normalized_columns(
    tmp_path, monkeypatch, connection, local_api
):
    from dlt_altertable import altertable, altertable_adapter

    monkeypatch.setenv("SCHEMA__NAMING", "snake_case")
    pipeline = dlt.pipeline(
        pipeline_name="sorted_layout",
        destination=altertable(**DESTINATION_OPTIONS),
        dataset_name="raw",
        pipelines_dir=str(tmp_path / "pipelines"),
    )
    resource = altertable_adapter(
        dlt.resource(
            [{"stats": {"eventScore": score}} for score in (2, 3, 1)],
            name="events",
            max_table_nesting=1,
        ),
        sort={"column": "stats__eventScore", "direction": "desc"},
    )

    pipeline.run(resource)

    assert connection.execute("SELECT stats__event_score FROM lakehouse.raw.events").fetchall() == [
        (3,),
        (2,),
        (1,),
    ]
