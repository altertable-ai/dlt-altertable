# dlt-altertable

[![CI](https://github.com/altertable-ai/dlt-altertable/actions/workflows/ci.yml/badge.svg)](https://github.com/altertable-ai/dlt-altertable/actions/workflows/ci.yml)
[![PyPI](https://img.shields.io/pypi/v/dlt-altertable)](https://pypi.org/project/dlt-altertable/)
[![Python 3.12+](https://img.shields.io/badge/python-3.12+-3776AB.svg)](https://www.python.org)
[![License: Apache 2.0](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](LICENSE)

Load [dlt](https://dlthub.com) sources into the [Altertable](https://altertable.ai) lakehouse,
then [query them](https://altertable.ai/docs/lakehouse/sql-engine) or read them back from Python.

- **Merges**: upsert by primary key with child tables and hard deletes, `scd2`, or `delete-insert`.
- **Schema evolution**: new columns appear automatically; descriptions become catalog comments.
- **Resumable runs**: incremental state survives fresh runners.
- **Verified loads**: `verify_load` reads the last load back and reports problems.
- **Local testing**: [test your pipelines](#test-your-pipelines) against a mock of the Altertable API.

## Install and configure

Requires Python 3.12+ and `dlt >= 1.31, < 2`.

```bash
uv add dlt-altertable
```

Set `.dlt/secrets.toml`:

```toml
[destination.altertable]
host = "api.altertable.ai"
catalog = "lakehouse"
username = "..."
password = "..."
```

| Setting | Fallback variable | Default |
| --- | --- | --- |
| `host` | `ALTERTABLE_HOST` | Required, the HTTP API host |
| `catalog` | `ALTERTABLE_CATALOG` | Required, must exist |
| `username`, `password` | `ALTERTABLE_USERNAME`, `ALTERTABLE_PASSWORD` | Required |
| `port` | `ALTERTABLE_PORT` | `443` |
| `tls` | `ALTERTABLE_TLS` | `true` |
| `compute_size` | `ALTERTABLE_COMPUTE_SIZE` | `XS` |
| `allow_destructive_refresh` | | `false` |

Settings also accept dlt environment variables (`DESTINATION__ALTERTABLE__HOST`, etc.) or
arguments to `altertable(...)`. The pipeline's `dataset_name` is the schema, defaulting to
`ALTERTABLE_SCHEMA`. Schemas are created automatically.

## Quickstart

```python
import dlt
from dlt_altertable import altertable


@dlt.resource(
    name="contacts",
    write_disposition="merge",
    primary_key="id",
    columns={"lastmodifieddate": {"dedup_sort": "desc"}},
)
def contacts():
    yield [
        {"id": 1, "email": "ada@example.com", "lastmodifieddate": 100},
        {"id": 2, "email": "grace@example.com", "lastmodifieddate": 100},
    ]


if __name__ == "__main__":
    pipeline = dlt.pipeline(pipeline_name="crm", destination=altertable, dataset_name="crm")
    pipeline.run(contacts())
    print(pipeline.dataset().contacts.arrow())
```

## Test your pipelines

Test your resources by loading them into
[altertable-mock](https://github.com/altertable-ai/altertable-mock), a local server that mocks the
Altertable API. Your tests run real loads, merges, and queries through this destination, without an
Altertable account.

Start the mock:

```bash
docker run --rm -d --name altertable-mock -p 127.0.0.1:15100:15000 \
  -e ALTERTABLE_MOCK_USERS=integration:integration \
  ghcr.io/altertable-ai/altertable-mock:latest
```

Point the destination at it in a pytest fixture, then load your own resource:

```python
from uuid import uuid4

import dlt
import pytest
from dlt_altertable import altertable

from my_project.resources import contacts


@pytest.fixture
def pipeline(tmp_path):
    return dlt.pipeline(
        pipeline_name="crm_test",
        destination=altertable(
            host="127.0.0.1",
            port=15100,
            tls=False,
            catalog="memory",
            username="integration",
            password="integration",
        ),
        dataset_name=f"crm_{uuid4().hex}",
        pipelines_dir=str(tmp_path),
    )


def test_an_updated_contact_replaces_the_stored_one(pipeline):
    new_email = "ada.lovelace@example.com"
    updated_contact = (
        contacts()
        .add_filter(lambda contact: contact["id"] == 1)
        .add_map(lambda contact: contact | {"email": new_email, "lastmodifieddate": 200})
    )
    pipeline.run(contacts())

    pipeline.run(updated_contact)

    stored_contacts = pipeline.dataset().contacts.select("id", "email").order_by("id").fetchall()
    assert stored_contacts == [(1, new_email), (2, "grace@example.com")]
```

- Settings passed to `altertable(...)` override environment variables and `.dlt/secrets.toml`, so
  this pipeline only loads into the mock.
- Keep `catalog="memory"`, the mock's default catalog.
- A new `dataset_name` and `pipelines_dir` isolate each test from other tests and real runs.

`docker stop altertable-mock` discards the data. In GitHub Actions, run the mock as a service
container, like [this repository's CI](https://github.com/altertable-ai/dlt-altertable/blob/main/.github/workflows/ci.yml).

## Loading

| Disposition | Behavior |
| --- | --- |
| `append` | Adds rows. |
| `replace` | Stages every file, then replaces the rows of the table and its child tables in one transaction. |
| `merge` | Upserts by `primary_key` by default; also runs `scd2` and `delete-insert`. |

Upsert requires a non-nullable primary key. In the example, `dedup_sort` keeps the highest
`lastmodifieddate` per `id`, comparing incoming and stored rows. Upsert rejects `merge_key` and
ascending `dedup_sort`.

`scd2` and `delete-insert` follow [dlt's merge strategies](https://dlthub.com/docs/general-usage/merge-loading)
and commit each load in one transaction. `scd2` retires records missing from a load and rejects
`hard_delete`. `delete-insert` replaces the stored rows that share a loaded `primary_key` or
`merge_key`, without comparing `dedup_sort` with stored rows. `insert-only` and `cdc` are
unsupported.

Nested data defaults to JSON strings (`max_table_nesting=0`). Set
`altertable(naming_convention="snake_case", max_table_nesting=None)` to flatten objects into columns
and lists into child tables.

Nested upserts replace children and require one root per primary key per load.
With child tables or `hard_delete`, send complete records when inserting or updating:
omitted fields become null and omitted lists are cleared.
Flat upserts without `hard_delete` preserve columns absent from incoming files and reject
`source_filter` and `skip_unchanged_rows`.

Use `columns={"deleted": {"hard_delete": True}}` to delete records and their children
([dlt deletion rules](https://dlthub.com/docs/general-usage/merge-loading#delete-records)).

Append commits one file at a time, so retried appends can duplicate rows. A failed replace leaves
the previous rows in place until the resumed load commits.

## Partitioning and sorting

```python
from dlt_altertable import altertable_adapter, altertable_partition

resource = altertable_adapter(
    contacts(),
    partition=altertable_partition.bucket(16, "id"),
    sort={"column": "lastmodifieddate", "direction": "desc"},
)
pipeline.run(resource)
```

Pass `partition=[]` to reset. Sort keys apply only to new tables. Loads then write files sorted on
them, which filters on those keys can skip; upserts write unsorted files until compaction sorts them.
Directions are `asc` (default) or `desc`.

## Descriptions

Table and column `description` hints, such as `columns={"id": {"description": "Order id"}}`,
become comments in the Altertable catalog. Column comments track changes. Table comments are
set when the table is created.

## Performance

Override defaults with [dlt configuration](https://dlthub.com/docs/reference/performance):

```bash
export DATA_WRITER__FILE_MAX_BYTES=268435456  # 256 MiB (0 disables byte-based rotation)
export DATA_WRITER__COMPRESSION=zstd
```

`altertable(max_parallel_load_jobs=2)` allows parallel uploads, subject to `LOAD__WORKERS`.

## Read and verify

```python
from dlt_altertable import verify_catalog, verify_load

rows = pipeline.dataset().contacts.limit(10).fetchall()
print(verify_catalog())
print(verify_load(pipeline))
```

Verification helpers return a list of problems. `[]` means none found.
For Arrow inputs with `append` or `merge`, set
`NORMALIZE__PARQUET_NORMALIZER__ADD_DLT_LOAD_ID=true` before loading to use `verify_load`.

Reads buffer results in memory. Use `.arrow()` for Arrow or `.df()` for pandas.

## Operational notes

Destructive refresh requires `altertable(allow_destructive_refresh=True)`.
Use `refresh="drop_resources"` to drop and recreate selected resource tables and reset their state.
Use `refresh="drop_data"` to clear their rows and reset their state while preserving the schema.

- Fresh runners restore incremental state with the same pipeline name, catalog, and schema.
  Persist `pipelines_dir` to resume unfinished loads.
- Keep the one-hour request timeout: a timed-out request can still complete on the server.

## Develop

```bash
uv run --locked pytest
uv run --locked ruff check .
uv run --locked ruff format --check .
uvx ty check src
```

Install the Git hooks with `uvx pre-commit install`.

Run the HTTP integration tests against the mock from [Test your pipelines](#test-your-pipelines):

```bash
DLT_ALTERTABLE_INTEGRATION=1 uv run --locked pytest tests/integration
```

[Apache 2.0](LICENSE).
