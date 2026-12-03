from dlt_altertable import altertable_adapter, altertable_partition


def test_adapter_accepts_typed_lists() -> None:
    columns = ["category"]
    table = altertable_adapter([], partition=columns).compute_table_schema()
    assert table.get("x-altertable-partition") == [{"column": "category", "transform": "identity"}]

    partitions = [altertable_partition.year("created_at")]
    table = altertable_adapter([], partition=partitions).compute_table_schema()
    assert table.get("x-altertable-partition") == [{"column": "created_at", "transform": "year"}]


def test_adapter_accepts_tuples() -> None:
    table = altertable_adapter(
        [], partition=("category", altertable_partition.year("created_at"))
    ).compute_table_schema()
    assert table.get("x-altertable-partition") == [
        {"column": "category", "transform": "identity"},
        {"column": "created_at", "transform": "year"},
    ]
