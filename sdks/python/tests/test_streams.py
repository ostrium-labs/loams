"""SDK2 Task 2's `python_stream_resume_with_cursor`.

R7: a server stream hands out cursors, and a reconnect has to resume from the
last one. Resuming from the beginning instead would silently miss everything
that changed while the client was disconnected, which is the failure this exists
to prevent -- so the cursor, not the message count, is what decides where the
reconnect starts.

Two halves, because they fail differently:

* **Over the wire**, against an in-process server that answers HTTP 200 with the
  refusal *inside* the Connect streaming envelope: an SDK that only looks at the
  status reports a healthy empty stream. `admin.audit.watch` is bound, so it
  runs here.
* **Against a stub**, for the reconnect itself. The corpus's stream-resume
  scenarios and its heartbeat scenario are all `WatchApprovals`, which no SDK
  binds -- `loams.approvals.v1` carries no `loams.options.v1.module` option, so
  the generator emits no binding and there is nothing to call. They are named in
  `test_conformance_corpus.py`'s account of what cannot be run, rather than here:
  `check-languages.mjs` counts fixtures per language by scanning sources for the
  names in `manifest.required`, so mentioning one here would report it as run.
  The resume semantics are driven against a stub here.

`WatchAuditEventsResponse` carries a `cursor` field, which is the default reader;
the re-open request is supplied by the caller -- which is the shape `streams.py`
documents.
"""

from __future__ import annotations

import asyncio
import base64
import http.server
import json
import threading

import pytest

from connectrpc.code import Code

from loams import (
    AsyncLoams,
    TokenExpiredError,
    FeatureNotInVariantError,
    Loams,
    LoamsError,
    UnimplementedError,
    UnavailableError,
)
from loams._gen.facade import MODULES
from loams.errors.v1.errors_pb2 import ErrorInfo
from loams.admin.v1.audit_pb2 import (
    AuditEvent,
    Heartbeat,
    WatchAuditEventsRequest,
    WatchAuditEventsResponse,
)
from loams.runtime.streams import ResumeOptions, async_watch, watch
from loams.runtime.token_source import refreshing

WATCH_RPC = "loams.admin.v1.AuditService/WatchAuditEvents"


def _watch_binding():
    for module in MODULES:
        if module.name != "admin.audit":
            continue
        for call in module.calls:
            if call.name == "watch":
                return call
    raise AssertionError("admin.audit.watch is not in the generated facade")


def _event(n: int) -> WatchAuditEventsResponse:
    """One appended event whose cursor is `ts:<n>`."""
    return WatchAuditEventsResponse(append=AuditEvent(), cursor=f"ts:{n}")


def _heartbeat() -> WatchAuditEventsResponse:
    """A heartbeat carries no cursor."""
    return WatchAuditEventsResponse(heartbeat=Heartbeat())


def _n(message: WatchAuditEventsResponse) -> int:
    """The position a message stands for: its cursor, or -1 for a heartbeat."""
    return int(message.cursor.removeprefix("ts:")) if message.cursor else -1


def _fresh() -> WatchAuditEventsRequest:
    return WatchAuditEventsRequest(snapshot_size=1)


def _resume_request(cursor: str | None, original: WatchAuditEventsRequest) -> WatchAuditEventsRequest:
    """Re-open after the last cursor, as `WatchAuditEventsRequest.resume_cursor` documents."""
    if cursor is None:
        return _fresh()
    return WatchAuditEventsRequest(resume_cursor=cursor)


def test_python_stream_resume_with_cursor() -> None:
    """The required test: a reconnect resumes, it does not restart."""
    binding = _watch_binding()
    reopened: list[str | None] = []

    def open_stream(request: WatchAuditEventsRequest, options: object = None):
        # The first open is a fresh session; the reconnect carries a resume.
        reopened.append(None if request.resume_cursor else "fresh")
        if len(reopened) == 1:
            yield _event(1)
            yield _event(2)
            yield _event(3)
            raise UnavailableError("the node went away", code=Code.UNAVAILABLE)
        # The reconnect starts where the client left off, not at the beginning.
        assert request.resume_cursor == "ts:3", (
            f"the reconnect resumed at {request.resume_cursor!r}, want ts:3"
        )
        yield _event(4)
        yield _event(5)

    seen: list[int] = []
    resume = ResumeOptions(
        resume=_resume_request,
                max_retries=3,
        on_cursor=lambda cursor, message: seen.append(int((cursor or "ts:0").removeprefix("ts:"))),
    )

    versions = [_n(t) for t in watch(binding, open_stream, _fresh(), None, resume)]

    # Five transitions, no gap and no repeat: the reconnect resumed at 3 and
    # carried on with 4. Restarting would have replayed 1,2,3 and losing the
    # cursor would have skipped 4 and 5.
    assert versions == [1, 2, 3, 4, 5], f"the stream produced {versions}"
    assert len(reopened) == 2, f"the stream was opened {len(reopened)} times, want 2"


def test_a_message_without_a_cursor_does_not_erase_the_remembered_one() -> None:
    """A heartbeat carries no cursor and must not reset the position to none."""
    binding = _watch_binding()
    reopened: list[WatchAuditEventsRequest] = []

    def open_stream(request: WatchAuditEventsRequest, options: object = None):
        reopened.append(request)
        if len(reopened) == 1:
            yield _event(1)
            # A heartbeat: it carries no cursor and so has nothing new, which is
            # what keeps an idle watch alive.
            yield _heartbeat()
            raise UnavailableError("the node went away", code=Code.UNAVAILABLE)
        yield _event(2)

    resume = ResumeOptions(
        resume=_resume_request,
                max_retries=2,
    )
    versions = [
        _n(t)
        for t in watch(binding, open_stream, _fresh(), None, resume)
    ]
    assert versions == [1, -1, 2]
    assert reopened[1].resume_cursor == "ts:1", (
        f"the reconnect resumed at {reopened[1].resume_cursor!r}, want 1"
    )


def test_a_failure_a_retry_cannot_answer_is_reported_not_spun_on() -> None:
    """An `unimplemented` stream is not a disconnect; retrying it loops forever."""
    binding = _watch_binding()
    opens = 0

    def open_stream(request: WatchAuditEventsRequest, options: object = None):
        nonlocal opens
        opens += 1
        raise UnimplementedError(
            "Watch is not implemented in this variant yet", code=Code.UNIMPLEMENTED
        )
        yield  # pragma: no cover - unreachable, keeps this a generator

    resume = ResumeOptions(resume=_resume_request, max_retries=5)
    with pytest.raises(UnimplementedError):
        list(watch(binding, open_stream, _fresh(), None, resume))
    assert opens == 1, f"an unimplemented stream was opened {opens} times, want 1"


def test_without_a_resume_policy_the_stream_reopens_from_the_beginning() -> None:
    """The honest default: it may repeat rather than silently skipping.

    Guessing a cursor the caller never supplied would skip changes with nothing
    to show for it, so the default is to re-open and let the caller's de-dup
    notice the repeat.
    """
    binding = _watch_binding()
    requests: list[WatchAuditEventsRequest] = []

    def open_stream(request: WatchAuditEventsRequest, options: object = None):
        requests.append(request)
        if len(requests) == 1:
            yield _event(1)
            raise UnavailableError("the node went away", code=Code.UNAVAILABLE)
        yield _event(2)

    versions = [
        _n(t) for t in watch(binding, open_stream, _fresh())
    ]
    assert versions == [1, 2]
    assert len(requests) == 2
    assert requests[1].resume_cursor == "", "the default re-opened with a resume cursor"
    assert requests[1].snapshot_size == 1, "and from the caller's original request"


class _EnvelopeServer:
    """Serves one Connect end-of-stream error frame, as `loams dev` does.

    The refusal is inside the envelope behind an HTTP 200, which is the whole
    point: an SDK that reports the status code reports a healthy empty watch.
    """

    def __init__(self, reason: str) -> None:
        info = ErrorInfo(reason=reason)
        detail = json.dumps(
            {
                "type": "loams.errors.v1.ErrorInfo",
                "value": base64.b64encode(info.SerializeToString()).decode("ascii"),
            }
        )
        payload = json.dumps(
            {
                "error": {
                    "code": "unimplemented",
                    "message": "loams.admin.v1.AuditService/WatchAuditEvents is not in the standard variant",
                    "details": [json.loads(detail)],
                }
            }
        ).encode()
        frame = bytes([0x02]) + len(payload).to_bytes(4, "big") + payload
        outer = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args: object) -> None:
                """Keep the test output clean."""

            def do_POST(self) -> None:
                self.rfile.read(int(self.headers.get("content-length", "0")))
                self.send_response(200)
                self.send_header("content-type", "application/connect+json")
                self.send_header("content-length", str(len(frame)))
                self.end_headers()
                self.wfile.write(frame)

        self._httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self._httpd.server_address[1]}"
        # Binding is not serving: without this a request hangs instead of
        # failing, which reads like an SDK bug rather than a harness one.
        self._serving = threading.Thread(target=self._httpd.serve_forever, daemon=True)
        self._serving.start()

    def close(self) -> None:
        self._httpd.shutdown()
        self._httpd.server_close()
        self._serving.join(timeout=5)


def test_a_stream_refusal_is_read_out_of_the_envelope() -> None:
    """HTTP 200, and the failure is inside the end-of-stream frame.

    R7 and R8 on a stream: the refusal has to arrive as the reason the server
    gave, not as an empty stream and not as a bare `InternalError`. This is the
    behaviour the former `live_watch` recording pinned against the corpus.
    """
    started = _EnvelopeServer("feature_not_in_variant")
    try:
        # `proto_json` because the frame is Connect JSON. The SDK's default is
        # the binary encoding, which is correct -- see the note on the recorded
        # case below for why the corpus cannot serve that here.
        with Loams(started.url, proto_json=True) as client:
            with pytest.raises(FeatureNotInVariantError) as caught:
                list(client.modules["admin.audit"].watch(_fresh()))
    finally:
        started.close()
    assert caught.value.reason == "feature_not_in_variant", (
        f"the reason came back as {caught.value.reason!r}"
    )
    assert caught.value.hint is None or isinstance(caught.value.hint, str)


def test_the_async_stream_resumes_rather_than_restarts() -> None:
    """`async_watch` carries the cursor across a reconnect, exactly as `watch` does.

    The async path is a separate implementation, not a wrapper, so it needs its
    own proof: if it re-opened from the beginning the client would replay 1, 2, 3
    and if it lost the cursor it would skip 4 and 5.
    """
    binding = _watch_binding()
    reopened: list[str | None] = []

    async def open_stream(request: WatchAuditEventsRequest, options: object = None):
        reopened.append(None if request.resume_cursor else "fresh")
        if len(reopened) == 1:
            yield _event(1)
            yield _event(2)
            yield _event(3)
            raise UnavailableError("the node went away", code=Code.UNAVAILABLE)
        assert request.resume_cursor == "ts:3", (
            f"the reconnect resumed at {request.resume_cursor!r}, want ts:3"
        )
        yield _event(4)
        yield _event(5)

    resume = ResumeOptions(resume=_resume_request, max_retries=3)

    async def walk():
        return [
            _n(t)
            async for t in async_watch(
                binding, open_stream, _fresh(), None, resume
            )
        ]

    versions = asyncio.run(walk())
    assert versions == [1, 2, 3, 4, 5], f"the async stream produced {versions}"
    assert len(reopened) == 2, f"the async stream was opened {len(reopened)} times, want 2"


def test_a_heartbeat_does_not_erase_the_cursor_on_the_async_path() -> None:
    """A heartbeat is not a cursor, and must not reset the reconnect."""
    binding = _watch_binding()
    reopened: list[WatchAuditEventsRequest] = []

    async def open_stream(request: WatchAuditEventsRequest, options: object = None):
        reopened.append(request)
        if len(reopened) == 1:
            yield _event(1)
            yield _heartbeat()
            raise UnavailableError("the node went away", code=Code.UNAVAILABLE)
        yield _event(2)

    resume = ResumeOptions(resume=_resume_request, max_retries=2)

    async def walk():
        return [
            _n(t)
            async for t in async_watch(
                binding, open_stream, _fresh(), None, resume
            )
        ]

    assert asyncio.run(walk()) == [1, -1, 2]
    assert reopened[1].resume_cursor == "ts:1", (
        f"the async reconnect resumed at {reopened[1].resume_cursor!r}, want 1"
    )


def test_an_unimplemented_async_stream_is_reported_not_spun_on() -> None:
    """`unimplemented` is not a disconnect, so retrying it would loop forever."""
    binding = _watch_binding()
    opens = 0

    async def open_stream(request: WatchAuditEventsRequest, options: object = None):
        nonlocal opens
        opens += 1
        raise UnimplementedError(
            "Watch is not implemented in this variant yet", code=Code.UNIMPLEMENTED
        )
        yield  # pragma: no cover - unreachable, keeps this an async generator

    resume = ResumeOptions(resume=_resume_request, max_retries=5)

    async def walk():
        return [
            t
            async for t in async_watch(
                binding, open_stream, _fresh(), None, resume
            )
        ]

    with pytest.raises(UnimplementedError):
        asyncio.run(walk())
    assert opens == 1, f"an unimplemented async stream was opened {opens} times, want 1"


def test_an_async_stream_refusal_is_read_out_of_the_envelope() -> None:
    """End to end through `AsyncLoams.stream`, over a real connection.

    This is the only test that runs the wiring the sync one cannot: the async
    facade lookup, the generated async module method, connectrpc's async
    streaming client and `async_watch`, all against HTTP 200 with the refusal
    inside the envelope. `async_watch` on a stub proves the cursor logic; this
    proves the bytes still arrive.
    """
    started = _EnvelopeServer("feature_not_in_variant")

    async def walk() -> None:
        try:
            async with AsyncLoams(started.url, proto_json=True) as client:
                async for _ in client.modules["admin.audit"].watch(_fresh()):
                    pass
        finally:
            started.close()

    with pytest.raises(FeatureNotInVariantError) as caught:
        asyncio.run(walk())
    assert caught.value.reason == "feature_not_in_variant", (
        f"the reason came back as {caught.value.reason!r}"
    )


def test_async_loams_stream_reaches_the_same_failure() -> None:
    """`AsyncLoams.stream(...)` is a third door into the same machinery.

    The module call (`client.modules["admin.audit"].watch`) and the generic `stream` are separate
    wirings into `async_watch`, and the coroutine bug took out both. This one
    takes explicit `resume_options`, so it is the shape a caller who cares about
    the cursor would reach for.
    """
    started = _EnvelopeServer("feature_not_in_variant")

    async def walk() -> None:
        try:
            async with AsyncLoams(started.url, proto_json=True) as client:
                async for _ in client.stream(
                    "admin.audit",
                    "watch",
                    _fresh(),
                    resume_options=ResumeOptions(resume=_resume_request, ),
                ):
                    pass
        finally:
            started.close()

    with pytest.raises(FeatureNotInVariantError) as caught:
        asyncio.run(walk())
    assert caught.value.reason == "feature_not_in_variant"


def test_a_binding_error_is_raised_when_the_stream_is_opened_not_iterated() -> None:
    """The eager half stays eager: a bad call fails at the call, as it does sync.

    Only the token resolution is deferred, because it is the one thing that must
    be awaited. If the whole body moved into the generator, `client.stream` on a
    module that does not exist would return quietly and fail on first iteration,
    which is a worse error to get and a difference from the sync client.
    """
    async def open_bad_module() -> None:
        async with AsyncLoams("http://127.0.0.1:1") as client:
            with pytest.raises(LoamsError) as caught:
                client.stream("nosuchmodule", "watch", _fresh())
            assert "nosuchmodule" in str(caught.value)

    asyncio.run(open_bad_module())


# -- a stream that outlives its token ------------------------------------------


class _ExpiringStreamServer:
    """Rejects a stale bearer once, then streams a message.

    A watch is the one call a client holds open long enough for its credential to
    expire underneath it, so it is the call where "refresh and reconnect" has to
    work. `_mapped`/`_async_mapped` have to notice the refusal *before* the caller
    has seen a message -- so there is nothing to yield yet and nothing to resume
    from.

    The refusal is an HTTP 200 with the error inside an end-stream frame, because
    that is how Connect reports a streaming error and there is no other way to
    report one. Two wrong shapes got tried first, and both failed *silently*
    rather than loudly, which is the note worth keeping:

    - 401 with a framed end-stream: connectrpc does not read frames from a
      non-2xx, so it decoded a bare `UnauthenticatedError` with no reason -- which
      the runtime correctly refuses to refresh against.
    - 401 with `content-type: application/json`: that is the *unary* JSON content
      type, so the streaming client treated the body as one unary response, found
      no `Transition` in it, and returned an empty stream. No exception, no retry,
      one request. A watch that silently ends looks exactly like a healthy watch
      that saw no changes.

    So: 200, `application/connect+json`, and the end-stream payload is the error
    document wrapped as `{"error": {...}}` -- which is a different shape from the
    unwrapped `{"code": ..., "details": [...]}` a unary 401 uses.
    """

    def __init__(self, expected: str) -> None:
        self.expected = expected
        self.bearers: list[str] = []
        self._lock = threading.Lock()

        info = ErrorInfo(reason="token_expired", hint="refresh and try again")
        encoded = base64.b64encode(info.SerializeToString()).decode("ascii")
        refusal = json.dumps(
            {
                "error": {
                    "code": "unauthenticated",
                    "message": "the access token expired",
                    "details": [{"type": "loams.errors.v1.ErrorInfo", "value": encoded}],
                }
            }
        ).encode()
        refusal_frame = bytes([0x02]) + len(refusal).to_bytes(4, "big") + refusal

        message = _event(1).SerializeToString()
        message_frame = bytes([0x00]) + len(message).to_bytes(4, "big") + message
        # The end-of-stream frame carries the end-stream JSON document, which in
        # Connect is at least `{}`. A zero-length payload here parses as nothing
        # and the stream comes back *empty* rather than raising, which reads like
        # a client bug rather than a malformed frame -- the first version of this
        # test asserted [1] and got [].
        end_payload = b"{}"
        end_frame = bytes([0x02]) + len(end_payload).to_bytes(4, "big") + end_payload

        outer = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args: object) -> None:
                """Keep the test output clean."""

            def do_POST(self) -> None:
                # One request per connection. This test is the only one here that
                # gets a *second* request on the same socket -- the refresh-then-
                # reconnect -- and with keep-alive the reconnect races the tail of
                # the error response, which surfaced as a bare
                # `InternalError: Bad Request` about one run in six. Closing after
                # each response costs nothing at this size and removes the race.
                self.close_connection = True
                self.rfile.read(int(self.headers.get("content-length", "0")))
                bearer = self.headers.get("authorization", "")
                with outer._lock:
                    outer.bearers.append(bearer)
                if bearer != f"Bearer {outer.expected}":
                    # The label must match the codec the client asked for, or
                    # connectrpc rejects it with `invalid content-type ...
                    # expecting 'application/connect+proto'` before the reason is
                    # ever read. The end-stream *payload* stays JSON either way:
                    # the Connect protocol defines that frame as JSON regardless
                    # of codec, which is why `_EnvelopeServer` can label a JSON
                    # payload `+json` and this one labels the same shape `+proto`.
                    self.send_response(200)
                    self.send_header("content-type", "application/connect+proto")
                    self.send_header("content-length", str(len(refusal_frame)))
                    self.send_header("connection", "close")
                    self.end_headers()
                    self.wfile.write(refusal_frame)
                    return
                body = message_frame + end_frame
                self.send_response(200)
                self.send_header("content-type", "application/connect+proto")
                self.send_header("content-length", str(len(body)))
                self.send_header("connection", "close")
                self.end_headers()
                self.wfile.write(body)

        self._httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self._httpd.server_address[1]}"
        # Binding is not serving: without this the socket accepts into the
        # backlog and every request hangs instead of erroring.
        self._serving = threading.Thread(target=self._httpd.serve_forever, daemon=True)
        self._serving.start()

    def close(self) -> None:
        self._httpd.shutdown()
        self._httpd.server_close()
        self._serving.join(timeout=5)

    @property
    def attempts(self) -> int:
        with self._lock:
            return len(self.bearers)


def _expiring_fetch() -> "tuple[list[str], object]":
    """A source that seeds `stale` then refreshes to `fresh`, counting fetches."""
    lock = threading.Lock()
    fetches: list[str] = []

    def fetch() -> str:
        with lock:
            value = "stale" if not fetches else "fresh"
            fetches.append(value)
            return value

    return fetches, refreshing(fetch)


def test_a_stream_refreshes_its_token_and_reconnects() -> None:
    """One refresh, one reconnect, and the caller sees the message either way.

    Without this, a watch opened on a token that expires mid-flight simply dies:
    the reconnect is inside `_mapped`, and a bug there is invisible until a
    credential outlives a long-poll.
    """
    started = _ExpiringStreamServer("fresh")
    fetches, source = _expiring_fetch()
    try:
        with Loams(started.url, auth=source) as client:
            versions = [_n(t) for t in client.modules["admin.audit"].watch(_fresh())]
    finally:
        started.close()

    assert versions == [1], f"the stream produced {versions}"
    assert started.attempts == 2, (
        f"the server saw {started.attempts} attempts, want 2: {started.bearers}"
    )
    assert started.bearers[0] == "Bearer stale", f"the first attempt sent {started.bearers[0]!r}"
    assert started.bearers[1] == "Bearer fresh", f"the reconnect sent {started.bearers[1]!r}"
    # Two fetches: one seeding the empty cache, one for the refresh. A third would
    # mean the reconnect fetched again instead of reading the refreshed cache.
    assert fetches == ["stale", "fresh"], f"the source was fetched {fetches}"


def test_an_async_stream_refreshes_its_token_and_reconnects() -> None:
    """The async half, which is a separate implementation of the same decision.

    `_async_mapped` has its own `refreshed` flag and its own `await refresh()`; a
    bug in it would leave the async watch broken while the sync one recovered.
    """
    from loams import async_refreshing

    started = _ExpiringStreamServer("fresh")
    lock = threading.Lock()
    fetches: list[str] = []

    async def fetch() -> str:
        with lock:
            value = "stale" if not fetches else "fresh"
            fetches.append(value)
            return value

    async def walk() -> list[int]:
        async with AsyncLoams(started.url, auth=async_refreshing(fetch)) as client:
            return [
                _n(t)
                async for t in client.modules["admin.audit"].watch(_fresh())
            ]

    try:
        versions = asyncio.run(walk())
    finally:
        started.close()

    assert versions == [1], f"the async stream produced {versions}"
    assert started.attempts == 2, (
        f"the server saw {started.attempts} async attempts, want 2: {started.bearers}"
    )
    assert started.bearers == ["Bearer stale", "Bearer fresh"], (
        f"the async stream sent {started.bearers}"
    )
    assert fetches == ["stale", "fresh"], f"the async source was fetched {fetches}"


def test_a_stream_refreshes_at_most_once() -> None:
    """A second expiry is reported. Refreshing again turns an auth outage into a
    refresh storm, and the watch would never surface the failure at all."""
    started = _ExpiringStreamServer("never-matches")
    fetches, source = _expiring_fetch()
    try:
        with Loams(started.url, auth=source) as client:
            with pytest.raises(TokenExpiredError):
                list(client.modules["admin.audit"].watch(_fresh()))
    finally:
        started.close()

    assert started.attempts == 2, (
        f"the server saw {started.attempts} attempts, want 2, not a loop: {started.bearers}"
    )
    assert len(fetches) == 2, f"the source was fetched {len(fetches)} times, want 2"


def test_the_sync_client_stream_reads_a_message() -> None:
    """`Loams.stream(module, call, request)` -- the generic door -- on the sync side.

    `client.modules["admin.audit"].watch(...)` is the other door, and it is covered. This one was
    not called at all: the sync generic path had only its *refusals* tested, which
    is the shape of gap that leaves the success path unexecuted -- the same shape
    as `AsyncLoams.stream` returning a coroutine, which the async refusals never
    could have caught.
    """
    # The key matches straight away, so this exercises the generic wiring rather
    # than the refresh path (which has its own tests above).
    started = _ExpiringStreamServer("fresh")
    try:
        with Loams(started.url, api_key="fresh") as client:
            versions = [
                _n(t)
                for t in client.stream(
                    "admin.audit", "watch", _fresh()
                )
            ]
    finally:
        started.close()
    assert versions == [1], f"the sync generic stream produced {versions}"


def test_a_resume_that_returns_the_original_request_restarts_from_it() -> None:
    """`ResumeOptions(resume=...)` decides what the reconnect sends.

    A resume callable that hands back the original request re-opens from the
    beginning, which is correct -- and loses nothing but time -- for a stream
    whose snapshot is complete. The cursor is still tracked, but the caller chose
    not to use it, and the SDK does not second-guess that.
    """
    binding = _watch_binding()
    requests: list[WatchAuditEventsRequest] = []

    def open_stream(request: WatchAuditEventsRequest, options: object = None):
        requests.append(request)
        if len(requests) == 1:
            yield _event(1)
            raise UnavailableError("the node went away", code=Code.UNAVAILABLE)
        yield _event(2)

    # A resume callable that ignores the cursor.
    resume = ResumeOptions(
        resume=lambda _cursor, original: original,
        max_retries=3,
    )

    versions = [_n(t) for t in watch(binding, open_stream, _fresh(), None, resume)]

    assert versions == [1, 2], f"the stream produced {versions}"
    assert len(requests) == 2, f"the stream was opened {len(requests)} times, want 2"
    assert requests[1].resume_cursor == "", "the reconnect sent a cursor the caller did not ask for"


def test_on_cursor_sees_every_message_and_the_latest_value() -> None:
    """`on_cursor` is how a caller learns where to resume from, so it has to fire
    per message and carry the running value -- not just the last one seen."""
    binding = _watch_binding()
    seen: list[tuple[str | None, int]] = []

    resume = ResumeOptions(
        resume=_resume_request,
        on_cursor=lambda cursor, message: seen.append((cursor, _n(message))),
    )

    versions = [
        _n(t)
        for t in watch(
            binding,
            lambda request, options=None: iter([_event(1), _event(2), _event(3)]),
            _fresh(),
            None,
            resume,
        )
    ]

    assert versions == [1, 2, 3]
    assert [ts for _, ts in seen] == [1, 2, 3], (
        f"on_cursor saw {[ts for _, ts in seen]}, want one call per message"
    )
    assert seen[0][0] is not None, "the first on_cursor call carried no cursor"


def test_resume_options_can_declare_a_call_unsafe() -> None:
    """`retry_safe=False` on a stream means a disconnect is the caller's problem.

    `retry_safe` defaults to True for a stream because re-opening one is
    idempotent from the SDK's point of view, but a caller who has side effects
    attached to the cursor wants the failure surfaced instead.
    """
    binding = _watch_binding()
    opens = 0

    def open_stream(request: WatchAuditEventsRequest, options: object = None):
        nonlocal opens
        opens += 1
        raise UnavailableError("the node went away", code=Code.UNAVAILABLE)
        yield  # pragma: no cover - unreachable, keeps this a generator

    resume = ResumeOptions(resume=_resume_request, retry_safe=False, max_retries=5)

    with pytest.raises(UnavailableError):
        list(
            watch(
                binding,
                open_stream,
                _fresh(),
                None,
                resume,
            )
        )
    assert opens == 1, (
        f"a stream declared unsafe was re-opened {opens} times, want 1: the "
        "disconnect should have been reported, not retried"
    )


def test_a_module_and_its_repr_name_themselves() -> None:
    """`repr(loams.sql)` is what a debugger shows, so it has to say which module
    and which service -- two modules over the same service otherwise look alike."""
    with Loams("http://127.0.0.1:1") as client:
        text = repr(client.vector)
    assert "vector" in text and "QueryService" in text, f"the module repr was {text!r}"
