from collections.abc import Mapping
from typing import Literal, NotRequired, TypedDict, TypeGuard, cast, get_args

from dlt.common.data_writers.escape import escape_postgres_identifier
from dlt.common.destination.client import PreparedTableSchema
from dlt.common.exceptions import TerminalValueError
from dlt.common.schema import TTableSchema
from dlt.common.typing import TSortOrder

type PartitionTransform = Literal["identity", "year", "month", "day", "hour", "bucket"]

PARTITION_HINT: str = "x-altertable-partition"
SORT_HINT: str = "x-altertable-sort"
MAX_SIGNED_INT32 = 2**31 - 1


class PartitionKey(TypedDict):
    column: str
    transform: PartitionTransform
    buckets: NotRequired[int]


class SortKey(TypedDict):
    column: str
    direction: NotRequired[TSortOrder]


def is_partition_transform(value: object) -> TypeGuard[PartitionTransform]:
    return isinstance(value, str) and value in get_args(PartitionTransform.__value__)


def is_sort_direction(value: object) -> TypeGuard[TSortOrder]:
    return isinstance(value, str) and value in get_args(TSortOrder)


def layout_entries(keys: object, kind: str, allowed_fields: set[str]) -> list[Mapping[str, object]]:
    if not isinstance(keys, list):
        raise TerminalValueError(f"Altertable {kind} hints must be a list.")
    entries: list[Mapping[str, object]] = []
    for key in keys:
        entry = {"column": key} if isinstance(key, str) else key
        if not isinstance(entry, dict) or set(entry) - allowed_fields:
            raise TerminalValueError(f"Invalid Altertable {kind} key: {key!r}.")
        column = entry.get("column")
        if not isinstance(column, str) or not column or "\x00" in column:
            raise TerminalValueError(f"Invalid Altertable layout column: {column!r}.")
        entries.append(entry)
    return entries


def sort_keys(keys: object) -> list[SortKey]:
    normalized: list[SortKey] = []
    for entry in layout_entries(keys, "sort", {"column", "direction"}):
        direction = entry.get("direction", "asc")
        if not is_sort_direction(direction):
            raise TerminalValueError(f"Unsupported sort direction: {direction!r}.")
        normalized.append({"column": cast(str, entry["column"]), "direction": direction})
    return normalized


def partition_keys(keys: object) -> list[PartitionKey]:
    normalized: list[PartitionKey] = []
    for entry in layout_entries(keys, "partition", {"column", "transform", "buckets"}):
        column = cast(str, entry["column"])
        transform = entry.get("transform", "identity")
        if not is_partition_transform(transform):
            raise TerminalValueError(f"Unsupported partition transform: {transform!r}.")
        item: PartitionKey = {"column": column, "transform": transform}
        buckets = entry.get("buckets")
        if transform == "bucket":
            if type(buckets) is not int or not 0 < buckets <= MAX_SIGNED_INT32:
                raise TerminalValueError(
                    f"Bucket count must be a signed 32-bit integer in 1..{MAX_SIGNED_INT32}."
                )
            item["buckets"] = buckets
        elif "buckets" in entry:
            raise TerminalValueError("Only bucket transforms accept a bucket count.")
        if item in normalized:
            raise TerminalValueError(f"Duplicate Altertable partition key: {entry!r}.")
        normalized.append(item)
    return normalized


def sort_expressions(table: TTableSchema | PreparedTableSchema) -> list[str] | None:
    if any("sort" in column for column in table["columns"].values()):
        raise TerminalValueError(
            "The sort column hint has no direction. Use altertable_adapter(sort=...) instead."
        )
    if SORT_HINT not in table:
        return None
    keys = sort_keys(table.get(SORT_HINT))
    require_append_or_merge(table)
    return [f"{layout_column(table, key['column'])} {key['direction'].upper()}" for key in keys]


def partition_expressions(table: TTableSchema | PreparedTableSchema) -> list[str] | None:
    if PARTITION_HINT in table:
        keys = partition_keys(table.get(PARTITION_HINT))
    elif any("partition" in column for column in table["columns"].values()):
        for column in table["columns"].values():
            if "partition" in column and type(column["partition"]) is not bool:
                raise TerminalValueError("Standard partition column hints must be bool.")
        keys = partition_keys(
            [name for name, column in table["columns"].items() if column.get("partition")]
        )
    else:
        return None
    require_append_or_merge(table)
    return [_partition_expression(table, key) for key in keys]


def require_append_or_merge(table: TTableSchema | PreparedTableSchema) -> None:
    if table.get("write_disposition") == "replace":
        raise TerminalValueError(
            "Altertable layout hints require append or merge. Replace recreates the table."
        )


def layout_column(table: TTableSchema | PreparedTableSchema, name: str) -> str:
    if name not in table["columns"]:
        raise TerminalValueError(f"Table {table['name']}: layout column {name!r} does not exist.")
    return escape_postgres_identifier(name)


def _partition_expression(table: TTableSchema | PreparedTableSchema, key: PartitionKey) -> str:
    name = key["column"]
    column = layout_column(table, name)
    transform = key["transform"]
    data_type = table["columns"][name].get("data_type")
    if transform in ("year", "month", "day", "hour") and (
        data_type not in ("date", "timestamp") or (transform == "hour" and data_type == "date")
    ):
        raise TerminalValueError(
            f"Table {table['name']}: {transform} cannot partition {name!r} ({data_type})."
        )
    if transform == "identity":
        return column
    if transform == "bucket":
        return f"bucket({key['buckets']}, {column})"
    return f"{transform}({column})"
