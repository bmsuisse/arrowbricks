# arrowbricks_core

Rust implementation of [arrowbricks](https://github.com/bmsuisse/arrowbricks)'
hot path -- statement submit/poll, bounded-concurrency chunk fetch, the
`chunk_index` reorder buffer, Arrow-IPC decode/write, and NDJSON encode via
[arrow-rs](https://github.com/apache/arrow-rs) -- exposed to Python via
[PyO3](https://pyo3.rs). Every statement also requests LZ4-compressed
cloud-fetch chunks by default (`result_compression: "LZ4_FRAME"`, matching
`databricks-sql-connector`'s own default; `compress_results=False` opts out
at runtime, no rebuild needed) and transparently decompresses them
(`lz4_flex`, pure Rust) right after download -- less data over the wire,
~2x faster chunk-fetch time measured against a real 120-column/100k-row
table.

The crate is published on [crates.io](https://crates.io/crates/arrowbricks_core)
as a plain Rust library, and is also what the `arrowbricks` Python package is
built from: with the `python` feature it compiles into that wheel as its
submodule `arrowbricks._core` (see the repo root `pyproject.toml`'s
`[tool.maturin]`). `arrowbricks`'s own `Cursor`/`DatabricksClient`/
`stream_query_json` all delegate to it directly.

## Use from Rust

```toml
[dependencies]
arrowbricks_core = "6"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

```rust,no_run
use std::sync::Arc;
use arrowbricks_core::client::DbClient;
use arrowbricks_core::pipeline;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = Arc::new(DbClient::new("adb-123.azuredatabricks.net", "warehouse-id", "token"));
    let mut result = pipeline::execute(client, "SELECT 1 AS one", None, None, None, false).await?;
    let (batches, _schema) = result.fetchall_arrow().await?;
    println!("{} batch(es)", batches.len());
    Ok(())
}
```

`DbClient`'s `with_*` builders set the protocol (Thrift by default, or the
REST API), concurrency, timeouts and retries; `with_token_provider` takes a
callback instead of a static token. Runnable version:
[`examples/query.rs`](examples/query.rs). No Python is involved: the `python`,
`extension-module` and `large-block-alloc` features are all off by default.
Background chunk fetching runs on a tokio runtime the crate owns, so you can
await its futures from any executor.

## Build

From the repo root (this crate has no `pyproject.toml` of its own -- the root
one's `manifest-path` points back at this directory's `Cargo.toml`):

```bash
uvx maturin develop --uv --release
```

This builds a mixed Python/Rust project: the compiled extension lands at
`src/arrowbricks/_core.<abi3>.so`, alongside `src/arrowbricks/_core.pyi` and
`src/arrowbricks/py.typed` (PEP 561) for editor autocomplete and
`mypy`/`pyright`/`ty` type-checking -- a compiled PyO3 extension has no type
info of its own without them.

Development/test builds retain source line information for backtraces but
omit full debug type data to reduce the Cargo cache. For full debugger
variable inspection, run with `CARGO_PROFILE_DEV_DEBUG=2`. Incremental
compilation stays enabled. Release builds optimize the Python/Arrow bridge
for size while keeping the IPC decoder at its existing optimization level.

## Quickstart

Importable directly (bypassing the `arrowbricks` Python wrapper) as
`arrowbricks._core`:

```python
import asyncio
from arrowbricks import _core


async def main():
    client = _core.Client(
        host="adb-1234567890.1.azuredatabricks.net",
        warehouse_id="abcd1234efgh5678",
        token="dapi...",
    )
    result = await client.execute("SELECT * FROM my_catalog.my_schema.my_table LIMIT 100")
    table = await result.fetchall_arrow()
    print(table.num_rows)


asyncio.run(main())
```

`table` implements the [Arrow C Data Interface](https://arrow.apache.org/docs/format/CDataInterface.html)
(`__arrow_c_stream__`/`__arrow_c_schema__`) -- any consumer that speaks that
protocol (DuckDB, pyarrow, polars, arro3) can import it with zero copies, no
extra dependency needed. The table itself only exposes `num_rows`,
`num_columns`, `column_names` and `len()`; to read values, import it into an
Arrow library first (e.g. `arro3.core.Table.from_arrow(table)`).

## API

- `Client(host, warehouse_id, *, token=None, token_provider=None, chunk_fetch_concurrency=64, http_timeout=60.0, wait_timeout="30s", warehouse_start_timeout=300.0, warehouse_confirmed_running_ttl_s=30.0, compress_results=True, protocol="thrift", retry_attempts=6, retry_max_wait_s=20.0)` -- exactly one of `token`/`token_provider`. `retry_attempts`/`retry_max_wait_s` tune the retry policy (total attempts, exponential-backoff ceiling in seconds) behind every retryable request this client makes; `retry_attempts` must be at least 1. `token_provider` is a callable (sync or async) returning a token string, called fresh on every request, no caching. `compress_results` requests LZ4-compressed cloud-fetch chunks (see above); set `False` to opt out. `protocol="thrift"` (the default, as of this crate's own real-workspace benchmarking -- see `AGENTS.md`'s design-invariant entry) speaks the same HiveServer2-compatible Thrift-over-HTTPS protocol `databricks-sql-connector` uses by default (`thrift.rs`, a hand-rolled `TBinaryProtocol` reader/writer -- no new Cargo dependency) -- measurably faster for small queries (its `ExecuteStatement` RPC can return a small result inline via `getDirectResults`, in the same call that submits the statement) at the cost of `prefer_inline` becoming a silent no-op (Thrift has no INLINE-disposition equivalent, and doesn't need one); never slower than SEA on any query shape tested. `protocol="sea"` instead talks to the REST Statement Execution API -- still fully supported, opt in explicitly if you have a reason to prefer it. On par with SEA for a large, multi-chunk result too -- `run_thrift_fetch_loop` (`pipeline.rs`) fans its chunk downloads out across a `chunk_fetch_concurrency`-sized worker pool spanning the *whole* result (pipelined with the sequential `FetchResults` discovery calls, not serialized behind them), the same concurrency shape as SEA's own `fetch_chunks_with_backpressure` (see `AGENTS.md`'s own entry on this).
- `Client.execute(statement, *, catalog=None, schema=None, parameters=None, prefer_inline=False) -> ResultSet` -- submits and starts background chunk fetching without pulling anything yet. `parameters` is Databricks' own named-parameter format (`[{"name":..., "value":..., "type":...}]`), passed straight through. `prefer_inline=True` submits with `disposition=INLINE, format=JSON_ARRAY` instead, for a caller who expects a small (well under Databricks' 25 MiB inline cap) result and wants to skip the chunk-fetch round trip -- the recognized INLINE byte-limit failure falls back to a second, normal `execute()`. If an already-succeeded result cannot be converted (including unsupported empty STRUCT arrays), it raises `ArrowbricksError` without resubmitting the statement. Use the byte-limit retry only with SQL that is safe to execute again. See `AGENTS.md`'s "Design invariants" section (in the root package) for the full reasoning and real-workspace verification behind this.
  - `ResultSet.fetchmany_arrow(n) -> Table` -- pulls/decodes only as many chunks as needed for `n` rows, buffering the rest; may return fewer than `n` once exhausted.
  - `ResultSet.fetchall_arrow() -> Table` -- drains everything remaining.
  - `ResultSet.fetchall_arrow_streamed(*, total_timeout_s=None)` -- same as `fetchall_arrow()`, but an async iterator yielding the `HEARTBEAT` singleton while pulling chunks instead of blocking silently (bridge e.g. an SSE connection through the download), then a `Table` exactly once. Raises if `total_timeout_s` elapses first.
  - `ResultSet.schema() -> list[tuple[str, str]] | None` -- the real decoded Arrow schema as `(name, type_name)` string pairs, once known (after >=1 fetch); `None` before that. Computed directly in Rust -- unlike a `Table`'s own `.schema`, this needs no arro3 install.
  - `ResultSet.statement_id`, `ResultSet.num_chunks`, `ResultSet.columns` (manifest-based pre-fetch schema estimate, also arro3-free).
- `Client.stream_ndjson_lines(statement, *, catalog=None, schema=None, parameters=None, total_timeout_s=None)` -- chunk-at-a-time: an async iterator yielding the `HEARTBEAT` singleton while waiting on the statement or any individual chunk, then a `list[str]` of NDJSON lines (one per row, explicit nulls, ISO-8601 timestamps) per chunk in logical order. Decode and JSON encoding both happen in Rust -- backs `stream_query_json` end to end.
- `Client.upload_volume_file(volume_path, data: bytes)` / `Client.download_volume_file(volume_path) -> bytes` / `Client.delete_volume_file(volume_path)` -- Unity Catalog volume files via the Files API. Delete treats a 404 as success (idempotent). Both raise a plain `RuntimeError` (message only) on failure.
- `write_ipc_stream(stream, buf)` -- free function; writes any object implementing `__arrow_c_stream__` (a `Table` from this crate, arro3, pyarrow, ...) as uncompressed Arrow-IPC stream bytes to a Python file-like object. No dependency needed regardless of the input's origin.
- `read_ipc_stream(data: bytes) -> Table` -- free function; the exact inverse of `write_ipc_stream`, parsing raw Arrow-IPC stream bytes back into a `Table`. No dependency needed regardless of where the bytes came from -- backs `arrowbricks.ReplayableArrowChunk`, which needs to re-parse the same cached bytes on every `__arrow_c_stream__` call. Decoding releases the Python interpreter lock so independent replay calls can run concurrently; decoded arrays retain ownership of the immutable input bytes.
- `HEARTBEAT` -- module-level singleton; compare with `is`, e.g. `if item is _core.HEARTBEAT: ...`.

## With DuckDB

DuckDB's `duckdb.sql()` resolves an unrecognized table name against local
Python variables via a replacement scan -- point it at the Arrow object
directly, no pandas/pyarrow conversion step, no extra dependency:

```python
import duckdb

result_set = await client.execute("SELECT * FROM my_catalog.my_schema.my_table")
result = await result_set.fetchall_arrow()
print(duckdb.sql("SELECT count(*) FROM result").fetchall())
```

Runnable version: [`examples/duckdb_query.py`](examples/duckdb_query.py).

## With FastAPI (Server-Sent Events)

The simplest streaming path is `stream_ndjson_lines`, which yields
ready-to-send NDJSON lines directly (see `arrowbricks.stream_query_json`,
built on exactly this):

```python
import json
from arrowbricks import _core


async def _sse(sql: str):
    async for item in client.stream_ndjson_lines(sql, total_timeout_s=300):
        if item is _core.HEARTBEAT:
            yield ": keep-alive\n\n"
            continue
        for line in item:
            yield f"data: {line}\n\n"
```

Runnable version: [`examples/fastapi_sse.py`](examples/fastapi_sse.py).

## Testing

```bash
cargo test                                      # the crate as a Rust dependency
cargo test --features python,large-block-alloc  # plus the PyO3 bindings
```

(Use `python`, not `extension-module`, for the second: `extension-module` skips
linking against libpython -- correct for the cdylib maturin ships, wrong for
a plain `cargo test` binary. See `Cargo.toml`'s `[features]` comment.)

`tests_py/` is this crate's own PyO3-level Python test suite (against the
actually-built extension) -- run explicitly by path (`uv run pytest
rust/arrowbricks_core/tests_py -v` from the repo root), not auto-discovered
by a bare `pytest`.

## License

MIT
