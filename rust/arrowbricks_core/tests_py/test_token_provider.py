"""Python-level regression test for token_provider bridging.

This exists specifically because the bug it guards against is invisible to
`cargo test`: calling a Python `token_provider` from inside a nested
`tokio::spawn`-ed chunk-fetch worker task requires the right asyncio
event-loop context to be propagated into that task (see python/'s
PyTokenProvider doc comment). `cargo test` never runs inside a real asyncio
event loop with real nested task contexts, so this class of bug can only be
caught by actually running the built extension against a real Python
asyncio loop with a multi-chunk result (forcing worker tasks to be spawned).
A single-chunk test wouldn't exercise it either -- the first token call
(warehouse status) always succeeds from the outer task; only chunk-index
resolution inside a spawned worker triggers the missing-event-loop case.
"""

import asyncio
import http.server
import io
import json
import re
import threading

import arro3.core as core
import arro3.io as aio
import pytest

from arrowbricks import _core as arrowbricks_core

WAREHOUSE_ID = "wh-test-123"
STATEMENT_ID = "stmt-abc"


def _build_chunk_bytes(lo: int, hi: int) -> bytes:
    ids = list(range(lo, hi))
    id_col = core.Array(ids, type=core.DataType.int64())
    table = core.Table.from_pydict({"id": id_col})
    buf = io.BytesIO()
    aio.write_ipc_stream(table, buf, compression=None)
    return buf.getvalue()


def _start_server(n_chunks: int, rows_per_chunk: int, seen_tokens: list):
    chunk_bytes = {i: _build_chunk_bytes(i * rows_per_chunk, (i + 1) * rows_per_chunk) for i in range(n_chunks)}
    port_holder: dict = {}

    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *a):
            pass

        def _record_token(self):
            # Recorded for *every* authenticated request, matched or not --
            # not just inside `_json` -- so this fixture's token-per-request
            # count stays accurate even for a request this handler doesn't
            # recognize (e.g. SEA session creation, 404s here but still
            # fetches and sends a real bearer token).
            auth = self.headers.get("Authorization", "")
            if auth.startswith("Bearer "):
                seen_tokens.append(auth.removeprefix("Bearer "))

        def _json(self, payload, code=200):
            body = json.dumps(payload).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            self._record_token()
            if self.path == f"/api/2.0/sql/warehouses/{WAREHOUSE_ID}":
                self._json({"state": "RUNNING"})
                return
            m = re.match(rf"^/api/2\.0/sql/statements/{STATEMENT_ID}/result/chunks/(\d+)$", self.path)
            if m:
                idx = int(m.group(1))
                link = f"http://127.0.0.1:{port_holder['port']}/_data/chunk-{idx}"
                self._json({"external_links": [{"external_link": link}]})
                return
            m = re.match(r"^/_data/chunk-(\d+)$", self.path)
            if m:
                body = chunk_bytes[int(m.group(1))]
                self.send_response(200)
                self.send_header("Content-Type", "application/vnd.apache.arrow.stream")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            # Content-Length: 0 explicit -- HTTP/1.1 keep-alive with no body
            # and no Content-Length leaves the client hanging until its own
            # timeout, since it can't tell the response is complete.
            self.send_response(404)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def do_POST(self):
            self._record_token()
            # Drain the body on every branch, even the 404 fallback -- an
            # unread body desyncs the next request on a kept-alive connection.
            length = int(self.headers.get("Content-Length", 0))
            body = self.rfile.read(length)
            if self.path == "/api/2.0/sql/statements":
                del body
                chunks = [{"chunk_index": i, "row_count": rows_per_chunk} for i in range(n_chunks)]
                self._json(
                    {
                        "statement_id": STATEMENT_ID,
                        "status": {"state": "SUCCEEDED"},
                        "manifest": {"chunks": chunks},
                    }
                )
                return
            self.send_response(404)
            self.send_header("Content-Length", "0")
            self.end_headers()

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.daemon_threads = True
    port_holder["port"] = server.server_address[1]
    threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True).start()
    return server, port_holder["port"]


@pytest.mark.asyncio
async def test_static_token_still_works():
    seen: list = []
    server, port = _start_server(n_chunks=3, rows_per_chunk=5, seen_tokens=seen)
    try:
        client = arrowbricks_core.Client(
            host=f"http://127.0.0.1:{port}", warehouse_id=WAREHOUSE_ID, token="fixed-token", protocol="sea"
        )
        result = await client.execute("SELECT * FROM t")
        table = await result.fetchall_arrow()
        assert table.num_rows == 15
        assert seen and all(t == "fixed-token" for t in seen)
    finally:
        server.shutdown()
        server.server_close()


@pytest.mark.asyncio
async def test_sync_token_provider_called_fresh_every_request():
    seen: list = []
    calls = {"n": 0}

    def provider() -> str:
        calls["n"] += 1
        return f"sync-{calls['n']}"

    server, port = _start_server(n_chunks=6, rows_per_chunk=5, seen_tokens=seen)
    try:
        client = arrowbricks_core.Client(
            host=f"http://127.0.0.1:{port}", warehouse_id=WAREHOUSE_ID, token_provider=provider, protocol="sea"
        )
        result = await client.execute("SELECT * FROM t")
        table = await result.fetchall_arrow()
        assert table.num_rows == 30
        # warehouse status + SEA session creation + submit + one chunk-index resolve per chunk
        assert len(seen) == 3 + 6
        assert len(set(seen)) == len(seen), f"token_provider must not be cached: {seen}"
    finally:
        server.shutdown()
        server.server_close()


@pytest.mark.asyncio
async def test_async_token_provider_works_from_nested_worker_tasks():
    """Regression test for the actual bug found during development: calling
    into_future from inside a tokio::spawn-ed chunk-fetch worker task failed
    with "no running event loop" because those tasks don't inherit the outer
    task's asyncio-loop context. Needs multiple chunks (so at least one
    chunk-index resolution happens inside a spawned worker, not the outer
    task) -- a single-chunk result wouldn't exercise this at all."""
    seen: list = []
    calls = {"n": 0}

    async def provider() -> str:
        calls["n"] += 1
        n = calls["n"]
        await asyncio.sleep(0)  # actually suspend, not just call-and-return
        return f"async-{n}"

    server, port = _start_server(n_chunks=8, rows_per_chunk=5, seen_tokens=seen)
    try:
        client = arrowbricks_core.Client(
            host=f"http://127.0.0.1:{port}",
            warehouse_id=WAREHOUSE_ID,
            token_provider=provider,
            chunk_fetch_concurrency=4,
            protocol="sea",
        )
        result_set = await client.execute("SELECT * FROM t")
        table = await result_set.fetchall_arrow()
        assert table.num_rows == 40
        assert calls["n"] == len(seen), "coroutine leak: provider calls vs delivered tokens mismatch"
        assert len(set(seen)) == len(seen), f"token_provider must not be cached: {seen}"
    finally:
        server.shutdown()
        server.server_close()


def test_async_token_provider_survives_a_new_event_loop_across_separate_asyncio_runs():
    """Regression test for a bug found in code review: `PyTokenProvider`
    cached the *first-ever* captured `TaskLocals` forever, pinning the whole
    `DbClient` -- which persists across many separate `execute()` calls, by
    design -- to whichever event loop happened to be running the first time
    a token was ever requested. A second, later `asyncio.run()` (a fresh
    loop -- the same shape as a restarted worker, or pytest-asyncio's own
    per-test loop) then scoped the awaited provider onto a loop that was
    already closed, failing with "Event loop is closed" instead of just
    using the current one. Not `@pytest.mark.asyncio` deliberately -- needs
    two genuinely separate `asyncio.run()` calls (two different loops), not
    one test-managed loop for the whole test."""
    seen: list = []
    calls = {"n": 0}

    async def provider() -> str:
        calls["n"] += 1
        await asyncio.sleep(0)  # actually suspend, not just call-and-return
        return f"async-{calls['n']}"

    server, port = _start_server(n_chunks=3, rows_per_chunk=5, seen_tokens=seen)
    try:
        client = arrowbricks_core.Client(
            host=f"http://127.0.0.1:{port}", warehouse_id=WAREHOUSE_ID, token_provider=provider, protocol="sea"
        )

        async def run_once() -> int:
            result_set = await client.execute("SELECT * FROM t")
            table = await result_set.fetchall_arrow()
            return table.num_rows

        assert asyncio.run(run_once()) == 15
        # A brand new event loop, same client/token_provider -- the bug:
        # locals captured during the first asyncio.run() were cached
        # forever, so this second run tried to scope the awaited provider
        # onto the now-closed first loop.
        assert asyncio.run(run_once()) == 15
    finally:
        server.shutdown()
        server.server_close()


@pytest.mark.asyncio
async def test_async_token_provider_on_a_cold_client_streams_ndjson_lines():
    """Regression test for 5.2.1: `stream_ndjson_lines` (what
    `stream_query_json` uses) submits its statement from a task the core
    spawns, so on a client that had never run `execute()` the very first
    token request came from a task with no event loop -- `AuthError:
    RuntimeError: no running event loop`. The loop is now captured when the
    iterator's `__anext__` awaitable is created and travels with the call
    into every task it spawns. Also checks the coroutine ran on this test's
    own loop, not some other one."""
    seen: list = []
    loops: list = []

    async def provider() -> str:
        loops.append(asyncio.get_running_loop())
        await asyncio.sleep(0)
        return f"async-{len(loops)}"

    server, port = _start_server(n_chunks=4, rows_per_chunk=5, seen_tokens=seen)
    try:
        client = arrowbricks_core.Client(
            host=f"http://127.0.0.1:{port}",
            warehouse_id=WAREHOUSE_ID,
            token_provider=provider,
            chunk_fetch_concurrency=2,
            protocol="sea",
        )
        lines = []
        async for item in client.stream_ndjson_lines("SELECT * FROM t"):
            if item is not arrowbricks_core.HEARTBEAT:
                lines.extend(item)
        assert [json.loads(line)["id"] for line in lines] == list(range(20))
        # warehouse status + SEA session creation + submit + one chunk-index resolve per chunk
        assert len(seen) == 3 + 4
        assert len(loops) == len(seen)
        assert all(lp is asyncio.get_running_loop() for lp in loops)
    finally:
        server.shutdown()
        server.server_close()


def test_client_requires_token_or_token_provider():
    with pytest.raises(ValueError, match="token"):
        arrowbricks_core.Client(host="https://example.com", warehouse_id=WAREHOUSE_ID, protocol="sea")


def test_client_rejects_both_token_and_token_provider():
    with pytest.raises(ValueError, match="not both"):
        arrowbricks_core.Client(
            host="https://example.com",
            warehouse_id=WAREHOUSE_ID,
            token="fake",
            token_provider=lambda: "fake",
            protocol="sea",
        )


@pytest.mark.parametrize(
    "kwarg",
    ["http_timeout", "warehouse_start_timeout", "warehouse_confirmed_running_ttl_s", "retry_max_wait_s"],
)
@pytest.mark.parametrize("bad_value", [-1.0, float("nan"), float("inf"), 1e30])
def test_client_rejects_invalid_duration_kwargs_with_value_error(kwarg: str, bad_value: float):
    """Regression test: the first three of these kwargs feed Rust's
    Duration::from_secs_f64, which panics on negative/NaN/infinite input -- a
    panic crossing the PyO3 boundary surfaces as an opaque PanicException
    instead of a catchable ValueError. Found via adversarial testing, not a
    real workload. `retry_max_wait_s` doesn't feed `Duration::from_secs_f64`
    directly (it's a plain f64 used in `2f64.powi(attempt).min(...)`), but
    shares the same validation loop in `PyDbClient::new` -- included here so
    a future refactor that narrows that loop's scope can't silently drop it
    without this test catching the regression."""
    with pytest.raises(ValueError, match="finite, non-negative"):
        arrowbricks_core.Client(
            host="https://example.com",
            warehouse_id=WAREHOUSE_ID,
            token="fake",
            protocol="sea",
            **{kwarg: bad_value},
        )


@pytest.mark.parametrize("bad_value", [2**62, 4097])
def test_client_rejects_absurd_chunk_fetch_concurrency_with_value_error(bad_value: int):
    """2**62 used to panic in tokio's Semaphore::new (PanicException), and a
    merely huge value would spawn that many download workers."""
    with pytest.raises(ValueError, match="chunk_fetch_concurrency"):
        arrowbricks_core.Client(
            host="https://example.com",
            warehouse_id=WAREHOUSE_ID,
            token="fake",
            protocol="sea",
            chunk_fetch_concurrency=bad_value,
        )
