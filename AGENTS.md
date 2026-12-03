# AGENTS.md

Guidance for coding agents changing dlt-altertable. What it does and how to use it: [README.md](README.md).

## Commands

| Task | Command |
|---|---|
| Lint, format check, type check | `uv run --locked ruff check .`, `uv run --locked ruff format --check .`, `uv run --locked ty check src` |
| Unit and local DuckLake tests | `uv run --locked pytest` |
| One test | `uv run --locked pytest tests/test_merge.py::test_name` |
| Another dlt release | `uv run --with "dlt[parquet]==1.31.0" pytest` |
| HTTP integration tests | start altertable-mock as in [Develop](README.md#develop), then `DLT_ALTERTABLE_INTEGRATION=1 uv run --locked pytest tests/integration` |

CI runs all of these but the dlt release check (`.github/workflows/ci.yml`). Run them before pushing.

## dlt

- `dlt[parquet]~=1.31` accepts every release from 1.31: check a change on 1.31 and on the newest
  release, not only on the locked one.
- Reuse dlt before adding code: its schema helpers (`dlt.common.schema.utils`), its merge SQL
  (`SqlMergeFollowupJob`) and its types. Override the narrowest hook instead of copying its SQL.
- `AltertableJobClient` is a custom `DestinationClient`, not a `SqlJobClientBase`: dlt features built
  on the SQL job client do not apply until they are wired here.
- Jobs for one table run in sequence (`loader_parallelism_strategy = "table-sequential"`).
- `# ty: ignore[rule]` is only for a dlt annotation that is wrong. ty fails on an unused one, so it
  goes when dlt fixes the type.

## Rules

- **No defensive code.** Validate configuration, hints and server responses; let anything else fail
  loudly.
- **Every test must fail when its behavior breaks.** Prove it against `main`'s version of the file,
  name the test after the failure it catches, and prefer a real load (`local_pipeline` on a local
  DuckLake) to asserting on `FakeServer` statements.
- **No comments.** Names, tests and docstrings on the public API carry intent.
- **The README states behavior and limits.** Change it in the same commit.
- **Commits follow Conventional Commits** (`feat:`, `fix:`, `perf:`, `refactor:`, `docs:`, `test:`,
  `ci:`, `chore:`). CI checks the pull request title.
- **Leave `CHANGELOG.md` alone**; release-please writes it.
- **Prose** in docs and commits uses no em dashes and no hyphens between clauses.
