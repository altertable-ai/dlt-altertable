from collections.abc import Sequence

from dlt.common.exceptions import TerminalValueError
from dlt.destinations.adapters import iceberg_partition as altertable_partition
from dlt.destinations.impl.filesystem.iceberg_adapter import PartitionSpec
from dlt.destinations.utils import get_resource_for_adapter
from dlt.extract import DltResource

from dlt_altertable.layout import PARTITION_HINT, SORT_HINT, SortKey, partition_keys, sort_keys

__all__ = ["altertable_adapter", "altertable_partition"]


def altertable_adapter(
    data: object,
    *,
    partition: str | PartitionSpec | Sequence[str | PartitionSpec] | None = None,
    sort: str | SortKey | Sequence[str | SortKey] | None = None,
) -> DltResource:
    """Set ordered partition and sort keys on a dlt resource."""
    if partition is None and sort is None:
        raise TerminalValueError("Specify partition or sort in altertable_adapter.")
    hints: dict[str, object] = {}
    if partition is not None:
        partitions: list[str | dict[str, object]] = []
        for key in _as_list(partition):
            if isinstance(key, str):
                partitions.append(key)
            elif isinstance(key, PartitionSpec) and key.partition_field is None:
                entry: dict[str, object] = {"column": key.source_column, "transform": key.transform}
                if key.param_value is not None:
                    entry["buckets"] = key.param_value
                partitions.append(entry)
            else:
                raise TerminalValueError("Use a column name or altertable_partition helper.")
        hints[PARTITION_HINT] = partition_keys(partitions)
    if sort is not None:
        hints[SORT_HINT] = sort_keys(_as_list(sort))
    resource = get_resource_for_adapter(data)
    resource.apply_hints(additional_table_hints=hints)
    return resource


def _as_list(keys: object) -> list[object]:
    return list(keys) if isinstance(keys, Sequence) and not isinstance(keys, str) else [keys]
