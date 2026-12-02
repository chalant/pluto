"""NATS JetStream as the `Log` of a run: a stream `<namespace>` (file storage) with subjects `<namespace>.>`; the bus topic
`t` is the subject `<namespace>.t`; one durable pull consumer per `JetStreamLog` reads the whole stream, in sequence order,
without acknowledgements (the bus keeps its own settled frontier, `LogBus`). The position of a message is its stream
sequence.

    log = JetStreamLog()                       # a new run: a new stream, a unique namespace
    bus = SerializingBus(LogBus(log), phases.codec())
    other = LogBus(JetStreamLog(log.namespace, create=False))   # another process attaching to the same run

`nats-py` is asyncio only: the client runs on an event loop of its own in a thread, and every call blocks on it, except
`append`: it hands the message to a sender task of that loop, which publishes in order (`publish_async`, one connection, so
the order of the stream is the order of the appends) and does not wait. The acknowledgement of a message is its coming back:
every message this log appended carries a header with the log's id and its number, and `read_new` does not return before
all the messages appended so far have been read back (the broker has stored them, in order), saying which entries are its
own and in which order. So one request answers both questions, "did the broker take my messages" and "what is new in the
log", and the position of an own message is the stream sequence of its entry.

Failures. A failure of the log is always a `BusError`, one class: `LogBus` keeps the first `BusError` of a read for good (the bus
cannot go on after a message it sent may be lost), so once the log has used up the retries below the run aborts at the next call
of the bus. Nothing above the log retries it: `publish_with_retry` (`pluto.control.phases`) repeats only `PublishFailed`, which
only the fault-injecting bus raises (and a retried publish would find the bus failed), so the log is where transient failures
are absorbed, and what it lets through is final. What it tolerates, per outage: a server that is down or unreachable for
`timeout` seconds (30 by default; the reconnect budget, and every `read_new(wait=...)` call has one overall deadline of
`timeout + max(0, wait)` from its start, bounding every read attempt by `min(remaining, _SLICE)` and abandoning stranded
API requests at once on a disconnect so they retry after reconnect), and a stream that answers "unavailable" (a leader
election) for `min(timeout, 5)` seconds. Longer is a `BusError` that names what failed; an outage of a host that does not
answer at all costs `connect_timeout` (5 s) more per reconnect attempt.

* Reconnect. The connection reconnects (`allow_reconnect`, an attempt every 0.1 s, `timeout` seconds in all, then `_on_closed`
  fails the log). nats-py keeps no buffer of publishes while it is down (`pending_size=0`): a request made then fails at once
  (`OutboundBufferLimitError`) and is made again by whoever made it: the sender task waits for the reconnect (and avoids
  calling `publish_async` while `not nc.is_connected` so nats-py 2.17's semaphore permit and future are not leaked), and a
  read retries (`_retry_read`) until its overall deadline.
* Publishes. Every message carries `Nats-Msg-Id: <log id>:<number>` (an append is unique by those two, whatever its bus-level id):
  the server stores a message whose id it saw within the stream's `duplicate_window` once and acknowledges the repeat with
  `duplicate`. When creating the stream the window is set explicitly, `max(120 s, 4 x timeout)` (at most `max_age`, which the
  server requires); when attaching (`create=False`), `_open` reads the existing stream's `duplicate_window` (and `max_age`)
  from `stream_info`. A message is published again only within half of that window of its first publish
  (`min(2 x timeout, window / 2)`): after that the log fails instead of risking a duplicate. A repeat the server stored twice
  anyway is a `BusError` when it is read back. Published again: the messages in flight (published, acknowledgement not seen)
  when the connection drops, once it is back; a publish refused at once because the connection is down; a message whose
  acknowledgement says "stream unavailable" (`NoStreamResponseError`). nats-py 2.17 has no acknowledgement timeout, and an
  answer that is an API error never reaches the message's future (`_handle_async_reply` raises it inside the reply handler
  instead): it arrives at `error_cb`, `_on_error`, which cannot tell which message it was for: 503 and 500
  (`ServiceUnavailableError`, `ServerError`) publish all the messages in flight again, any other (`BadRequestError`,
  `NotFoundError`, a malformed answer, a server `Permissions Violation`, or a `SlowConsumerError` subscription drop) is a
  `BusError` at once. `PubAck`s that never come are found by the read: the message does not come back within `timeout` (and
  reading an own message back retires any pending ack from `_inflight`). Permanent errors (`MaxPayloadError`, a bad subject
  or header, authorization/permissions, a closed connection) are not retried.
* Order. The bus relies on the stream holding the messages of a log in the order they were appended: the stream order is the
  dispatch order, and `LogBus` pairs the own entries it reads with its receipts in that order. One connection publishes in
  order, so that holds unless a message is published again after later ones were stored, which a reconnect does not do: every
  message in flight at the disconnect is published again in order after it, before anything newer; the ones the server had stored
  are a prefix of what the connection wrote (one TCP stream) and are dropped as duplicates, the rest is stored behind that
  prefix; and what nats-py had not even written yet when the connection dropped (its `_pending` buffer) would be flushed at the
  reconnect *before* the messages published again, behind a message lost on the wire, so `_on_disconnect` discards it (those
  messages are in flight too). No message is lost: one stays in the log's hands until its acknowledgement. What cannot be made
  right is the failed acknowledgement of a message N while later ones were already sent: they can be stored before N is, and the
  stream cannot be reordered. `read_new` raises a `BusError` that says so (`_ORDER_MESSAGE`) at the first own message that is read
  out of place, instead of going on with a stream that differs from the order of the appends.

`close()` finishes all its cleanup and then raises the first failure, so a message the broker refused cannot be lost silently at
the end of a run. A bus that attaches late (`create=False`) to a long stream reads all of it at once, within `timeout`:
a history longer than that is a `BusError`.

JetStream stores to disk with a periodic fsync (`sync_interval`, two minutes by default on the server): a crash of the
machine can lose acknowledged messages unless the server is configured otherwise.

Retention. The stream is the durable log of the run and keeps everything unless `max_messages`, `max_age` or `max_bytes` are
given (limits policy, the oldest messages are discarded first). `WorkQueue` and `Interest` retention are not usable: they delete
a message once consumers acknowledged it, and these consumers read without acks and from the start, so every late attach and
every replay would find the history gone. The stream and the consumer are deleted at close with `drop_on_close`; a process that
crashed leaves both (the consumer expires after a day, the stream stays), so a long-lived deployment sets limits and an orphaned
run is removed with `delete_stream(namespace)`.
"""

import asyncio
import importlib.metadata
import json
import math
import os
import socket
import threading
import urllib.parse
import uuid
from bisect import insort
from collections import deque
from collections.abc import Coroutine
from dataclasses import dataclass
from typing import Any

import nats
import nats.errors
import nats.js.errors
from nats.js.api import AckPolicy, ConsumerConfig, DeliverPolicy, StorageType, StreamConfig
from nats.js.errors import FetchDisconnectedError, NotFoundError

from pluto.bus.api import BusError

DEFAULT_URL = os.environ.get("PLUTO_NATS_URL", "nats://127.0.0.1:4222")

_LIMITS_MESSAGE = (
    "the stream's limits (max_messages, max_age, max_bytes) dropped messages before this log read them: a message of this "
    "log, or the entries of other writers, are missing. The limits must exceed what is written between two reads"
)

# a consumer that is not asked for messages for this long (seconds) is deleted by the server
_CONSUMER_IDLE = 24 * 3600.0
_BATCH = 1000
_SLICE = 1.0  # a request for own messages that are not stored yet waits this long, then looks at the failures again
_LOG_HEADER = "Pluto-Log"
_NUMBER_HEADER = "Pluto-N"
_MSG_ID_HEADER = "Nats-Msg-Id"  # `<log id>:<number>`
_RETRY_DELAY = 0.05  # the delay after a failed publish grows by this much per failure, to 0.2 s
_RECONNECT_WAIT = 0.1  # seconds between two attempts of nats-py to reach the server again
_UNAVAILABLE_SPAN = 5.0  # seconds a stream may answer "unavailable" (at most `timeout`) before the log gives up
_DUPLICATE_WINDOW = 120.0  # seconds, at least: what the server uses by default, set explicitly

_ORDER_MESSAGE = (
    "message {number} of this log was stored after messages that were appended after it: its acknowledgement failed (the stream "
    "was unavailable) while later messages were already sent, those were stored, and it was published again behind them. The "
    "stream no longer holds the messages of this log in the order they were appended, which the bus relies on (dispatch order, "
    "positions of receipts) and which cannot be repaired"
)
_DUPLICATE_MESSAGE = (
    "message {number} of this log is in the stream twice: a message that was published again was not dropped as a duplicate "
    "by the server (duplicate window {window:g} s)"
)

# What goes away by itself, so that the same publish or read can be made again. Checked against nats-py 2.17 (nats/aio/client.py,
# nats/js/client.py, nats/js/errors.py); anything else is permanent, and `ConnectionClosedError` too (a closed client never opens
# again: the reconnect budget is used up, `_on_closed`), as are `ConnectionDrainingError` (only after `drain()`, which is not
# called), the errors of the arguments (`MaxPayloadError`, `BadSubjectError`, `BadHeaderError`) and of the server's answer
# (`NotFoundError`, `BadRequestError`, other `APIError`, `json.JSONDecodeError` of a malformed answer: the message may be
# stored, but a retry cannot tell, nothing says what was wrong), and `OSError`s: nats-py does its socket I/O in its reader and
# flusher tasks and hands those errors to the reconnect logic, none is raised to a caller.
_CONNECTION_ERRORS = (
    nats.errors.OutboundBufferLimitError,  # publish or request while reconnecting, `pending_size=0` (client.py:1014); nothing sent
    nats.errors.ConnectionReconnectingError,  # client.py:922, `drain()` while reconnecting: not reached by publish, transient by meaning
    nats.errors.StaleConnectionError,  # client.py:1625,2479: handed to the reconnect logic, not raised to a caller; transient by meaning
)
_UNANSWERED_ERRORS = (
    TimeoutError,  # also asyncio.TimeoutError, nats.errors.TimeoutError, FlushTimeoutError, FetchTimeoutError, FetchDisconnectedError
    nats.js.errors.NoStreamResponseError,  # js/client.py:162,216: "no responders" (503 status): a stream without a leader, or gone
    nats.js.errors.TooManyStalledMsgsError,  # js/client.py:259: only with `wait_stall`, which is not used
    nats.js.errors.ServiceUnavailableError,  # 503 of the JetStream API (js/errors.py:101)
    nats.js.errors.ServerError,  # 500 of the JetStream API (js/errors.py:109)
)


def is_transient_error(error: BaseException) -> bool:
    """Whether a NATS error is transient: the publish or read that raised it can be made again (a publish with the same
    `Nats-Msg-Id`, which the server drops if it had stored the first)."""
    return isinstance(error, _CONNECTION_ERRORS + _UNANSWERED_ERRORS)


@dataclass(slots=True)
class _Outgoing:
    subject: str
    data: bytes
    number: int
    first_sent: float | None = None


def _number(item: _Outgoing) -> int:
    return item.number


def server_available(url: str = DEFAULT_URL, timeout: float = 0.5) -> bool:
    """Whether something accepts connections at the NATS url (tests that need a server skip when not)."""
    parsed = urllib.parse.urlparse(url)
    try:
        with socket.create_connection((parsed.hostname or "127.0.0.1", parsed.port or 4222), timeout=timeout):
            return True
    except OSError:
        return False


def jetstream_available(url: str = DEFAULT_URL, timeout: float = 3.0) -> bool:
    """Whether a NATS server at the url answers and has JetStream enabled (what the tests that need a broker check:
    a server without JetStream is as good as none). Must not be called from a running event loop."""
    if not server_available(url, min(timeout, 1.0)):
        return False

    async def check() -> bool:
        async def quiet(error):
            pass

        nc = await nats.connect(url, connect_timeout=timeout, allow_reconnect=False, error_cb=quiet)
        try:
            await nc.jetstream(timeout=timeout).account_info()
            return True
        except Exception:
            return False
        finally:
            await nc.close()

    try:
        return asyncio.run(asyncio.wait_for(check(), timeout * 2))
    except Exception:
        return False


class _Loop:
    """An asyncio event loop in a thread, for the synchronous callers."""

    def __init__(self) -> None:
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._loop.run_forever, name="jetstream-log", daemon=True)
        self._thread.start()

    def call(self, coroutine: Coroutine, timeout: float | None) -> Any:
        future = asyncio.run_coroutine_threadsafe(coroutine, self._loop)
        try:
            return future.result(timeout)
        except TimeoutError:
            future.cancel()  # a coroutine that timed out must not go on next to the next call
            raise

    def submit(self, function, *args) -> None:
        """Run `function` on the loop's thread, without waiting."""
        self._loop.call_soon_threadsafe(function, *args)

    def stop(self) -> None:
        if self._loop.is_running():
            self._loop.call_soon_threadsafe(self._loop.stop)
            self._thread.join(5)
        if not self._thread.is_alive() and not self._loop.is_closed():
            self._loop.close()


def delete_stream(namespace: str, url: str = DEFAULT_URL, timeout: float = 10.0) -> bool:
    """Deletes the stream of a run (and its consumers): what a crashed run leaves behind, since the stream is the durable log
    and is only dropped at close on request. True if it was there. Must not be called from a running event loop.

    It deletes a stream by name, so it also deletes the stream of a run that is still going: call it for runs that are
    over. It refuses (`BusError`) a stream whose subjects are not exactly the ones a run makes, `<namespace>.>`: a stream
    that is not a run's is not touched."""

    async def delete() -> bool:
        async def quiet(error):
            pass

        nc = await nats.connect(url, connect_timeout=timeout, allow_reconnect=False, error_cb=quiet)
        try:
            js = nc.jetstream(timeout=timeout)
            try:
                info = await js.stream_info(namespace)
            except NotFoundError:
                return False
            subjects = list(info.config.subjects or [])
            if subjects != [namespace + ".>"]:
                raise BusError(f"{namespace!r} is not a run's stream (its subjects are {subjects}): not deleted")
            return await js.delete_stream(namespace)
        finally:
            await nc.close()

    try:
        return asyncio.run(asyncio.wait_for(delete(), timeout * 2))
    except BusError:
        raise
    except Exception as error:
        raise BusError(f"cannot delete stream {namespace!r}: {error.__class__.__name__}: {error}") from error


class JetStreamLog:
    """The log of one run on a JetStream stream. See the module docstring.

    Parameters
    ----------
    namespace: str, optional
        The run: the stream's name. Default: a new unique one (`self.namespace`).
    create: bool
        Create the stream (a new run); False to attach to the stream of an existing run.
    drop_on_close: bool
        Delete the stream when this log is closed (tests, throw-away runs).
    storage: StorageType
        `FILE` (default) or `MEMORY`.
    timeout: float
        Seconds to wait for the server's answers (own messages coming back, a fetch).
    max_messages, max_age, max_bytes: optional
        The stream's limits (messages, seconds, bytes; the oldest messages are discarded first): the log's own
        retention, which a `LogBus`'s mirror (`Retention`) does not control. Unlimited by default. A bus that attaches
        after the limits dropped the first messages cannot replay from before the first one it reads (`PositionTooOld`).
    """

    first_position = 1  # JetStream sequences start at 1

    def __init__(
        self,
        namespace: str | None = None,
        *,
        create: bool = True,
        drop_on_close: bool = False,
        storage: StorageType = StorageType.FILE,
        url: str = DEFAULT_URL,
        timeout: float = 30.0,
        max_messages: int | None = None,
        max_age: float | None = None,
        max_bytes: int | None = None,
    ) -> None:
        self.namespace = namespace or "pluto" + uuid.uuid4().hex[:12]
        for name, value in (("max_messages", max_messages), ("max_bytes", max_bytes)):
            if value is not None and (value.__class__ is not int or value < 1):
                raise ValueError(f"{name} must be an int of at least 1 or None, got {value!r}")
        if max_age is not None and (
                isinstance(max_age, bool) or not isinstance(max_age, (int, float)) or not math.isfinite(max_age)
                or max_age <= 0):
            raise ValueError(f"max_age must be a finite number of seconds above 0 or None, got {max_age!r}")
        # the stream's own retention (LimitsPolicy, discard oldest): what the server keeps whatever the buses read
        self._limits = {
            key: value for key, value in (("max_msgs", max_messages), ("max_age", max_age), ("max_bytes", max_bytes))
            if value is not None}
        self._drop_on_close = drop_on_close
        self._timeout = timeout
        # the server drops a message whose Nats-Msg-Id it saw in this window (seconds; it may not exceed `max_age`); a message is
        # published again only within `_span` of its first publish, half the window
        self._window = max(_DUPLICATE_WINDOW, 4 * timeout)
        if max_age is not None:
            self._window = min(self._window, float(max_age))
        self._span = min(2 * timeout, self._window / 2)
        self._unavailable_span = min(timeout, _UNAVAILABLE_SPAN)
        self._prefix = self.namespace + "."
        self._id = uuid.uuid4().hex[:12]
        self._appended = 0  # messages handed to the log
        self._own_read = 0  # of those, the ones read back
        self._failure: BusError | None = None
        self._closed = False
        if not server_available(url, timeout=3.0):
            raise BusError(f"cannot connect to NATS at {url}: nothing accepts connections there")
        self._io = _Loop()
        try:
            self._nc, self._sub, self._consumer = self._call(self._open(url, create, storage))
        except BaseException:
            self._io.stop()
            raise

    async def _open(self, url, create, storage):
        self._new_queue: deque[_Outgoing] = deque()  # appended, not published yet, in number order
        self._retry_queue: list[_Outgoing] = []  # to be published again, in number order, before anything in `_new_queue`
        self._inflight: dict[asyncio.Future, _Outgoing] = {}  # published, acknowledgement not seen
        self._inflight_by_num: dict[int, asyncio.Future] = {}  # own message number -> pending ack future
        self._resent: set[int] = set()  # numbers published again after a failed acknowledgement, not read back yet
        self._wake = asyncio.Event()
        self._connected = asyncio.Event()
        self._disconnected = asyncio.Event()
        self._sending = False
        self._stopped = False  # `close` has sent what it could: the callbacks of the connection have nothing left to do
        self._epoch = 0  # incremented on disconnect to catch a publish_async suspended across it
        self._retry_after = 0.0  # loop time before which nothing is published
        self._failures = 0  # transient failures since the last acknowledgement
        self._unavailable_since: float | None = None  # loop time of the first "unavailable" since the last acknowledgement
        try:
            nc = await asyncio.wait_for(
                nats.connect(
                    url,
                    name="pluto-" + self.namespace,
                    connect_timeout=5,
                    allow_reconnect=True,
                    reconnect_time_wait=_RECONNECT_WAIT,
                    max_reconnect_attempts=max(1, math.ceil(self._timeout / _RECONNECT_WAIT)),
                    pending_size=0,
                    disconnected_cb=self._on_disconnect,
                    reconnected_cb=self._on_reconnect,
                    closed_cb=self._on_closed,
                    error_cb=self._on_error,
                ),
                10,
            )
        except Exception as error:
            raise BusError(f"cannot connect to NATS at {url}: {error.__class__.__name__}: {error}") from error
        self._nc = nc
        self._connected.set()
        js = nc.jetstream(timeout=self._timeout)
        created = False
        try:
            if not (
                isinstance(getattr(nc, "_pending", None), list)
                and type(getattr(nc, "_pending_data_size", None)) is int
            ):
                try:
                    version = importlib.metadata.version("nats-py")
                except importlib.metadata.PackageNotFoundError:
                    version = "unknown"
                raise BusError(
                    f"incompatible nats-py {version}: Client lacks _pending (list) and _pending_data_size (int), "
                    "which JetStreamLog needs to discard unsent buffered publishes on disconnect (tested with nats-py 2.17.0)"
                )
            if create:
                await js.add_stream(
                    StreamConfig(
                        name=self.namespace,
                        subjects=[self._prefix + ">"],
                        storage=storage,
                        duplicate_window=self._window,
                        **self._limits,
                    )
                )
                created = True
            else:
                info = await js.stream_info(self.namespace)
                window = info.config.duplicate_window
                if window and window > 0:
                    self._window = float(window)
                max_age = info.config.max_age
                if max_age and max_age > 0:
                    self._window = min(self._window, float(max_age))
                self._span = min(2 * self._timeout, self._window / 2)
            consumer = f"{self.namespace}-{uuid.uuid4().hex[:8]}"
            sub = await js.pull_subscribe(
                self._prefix + ">",
                durable=consumer,
                stream=self.namespace,
                config=ConsumerConfig(
                    ack_policy=AckPolicy.NONE, deliver_policy=DeliverPolicy.ALL, inactive_threshold=_CONSUMER_IDLE
                ),
            )
            self._js = js
            self._ack_seq: dict[int, int] = {}  # own message number -> stream sequence it was stored at, until read back
            self._read_seq = 0  # the highest stream sequence read
            self._sender = asyncio.create_task(self._send_loop())
        except BaseException:
            self._stopped = True
            # a failed open leaves nothing behind: not the stream this call made, not the connection
            try:
                if created:
                    await js.delete_stream(self.namespace)
            except BaseException:
                pass
            try:
                await nc.close()
            except BaseException:
                pass
            raise
        return nc, sub, consumer

    def _call(self, coroutine, timeout: float | None = None):
        timeout = self._timeout * 2 if timeout is None else timeout
        try:
            return self._io.call(coroutine, timeout)
        except BusError:
            raise
        except TimeoutError as error:
            raise BusError(f"NATS did not answer in time: {error.__class__.__name__}") from error
        except Exception as error:
            raise BusError(f"NATS: {error.__class__.__name__}: {error}") from error

    # Log

    def append(self, topic: str, data: bytes) -> None:
        self._appended += 1
        self._io.submit(self._enqueue, _Outgoing(self._prefix + topic, data, self._appended))

    def _enqueue(self, item: "_Outgoing") -> None:
        self._new_queue.append(item)
        self._wake.set()

    # the connection: what nats-py tells, on the loop of the log

    async def _on_disconnect(self) -> None:
        self._connected.clear()
        self._disconnected.set()
        self._epoch += 1
        if self._stopped:
            return
        # What nats-py wrote to the socket may be lost; what it had not written yet (`_pending`) is flushed at the reconnect,
        # before anything the log publishes then, so a message lost on the wire would be stored behind its successors. Both
        # kinds are in flight here: published again below, in order. (The buffer is not part of nats-py's public interface;
        # `pending_data_size` is, read-only. Verified once in `_open`.)
        self._nc._pending.clear()
        self._nc._pending_data_size = 0
        self._requeue_inflight(reordering=False)

    async def _on_reconnect(self) -> None:
        self._disconnected = asyncio.Event()
        self._retry_after = 0.0
        self._connected.set()
        self._wake.set()

    async def _on_closed(self) -> None:
        if not self._stopped:
            cause = self._nc.last_error
            failure = BusError(
                f"the connection to NATS was lost and not restored within {self._timeout:g} s: "
                f"{cause.__class__.__name__}: {cause}" if cause is not None else
                f"the connection to NATS was lost and not restored within {self._timeout:g} s"
            )
            if cause is not None:
                failure.__cause__ = cause
            self._latch(failure)
        self._disconnected.set()
        self._connected.set()
        self._wake.set()

    async def _on_error(self, error: BaseException) -> None:
        """The errors nats-py cannot raise to anyone. The connection's own are the reconnect logic's business; the ones that
        matter here are the server's answers to a publish that nats-py 2.17 raises in its reply handler, so that the future
        of the message never resolves (an API error, or a malformed answer; which message it was for is not known), a server
        permissions violation (which leaves the connection open and arrives only here), and a slow-consumer drop."""
        if self._stopped:
            return
        if isinstance(error, nats.errors.SlowConsumerError):
            failure = BusError(f"NATS dropped messages on the subscription (slow consumer): {error}")
            failure.__cause__ = error
            self._latch(failure)
            return
        is_permissions = type(error) is nats.errors.Error and "permissions violation" in str(error).lower()
        if not (isinstance(error, (nats.js.errors.APIError, json.JSONDecodeError)) or is_permissions):
            return
        if is_transient_error(error) and self._backoff(error):
            self._requeue_inflight(reordering=True)
        else:
            self._fail(error)

    def _requeue_inflight(self, reordering: bool) -> None:
        """Everything published and not acknowledged is published again. `reordering`: it may have been stored behind later
        messages (a failed acknowledgement, not a disconnect)."""
        lost = []
        for ack, item in list(self._inflight.items()):
            if ack.done():  # answered: its callback has not run yet, and deals with it
                continue
            ack.cancel()  # nats-py frees its slot for it, and a late answer is ignored
            del self._inflight[ack]
            if self._inflight_by_num.get(item.number) is ack:
                del self._inflight_by_num[item.number]
            if item.number > self._own_read:
                lost.append(item)
        self._resend(lost, reordering)

    def _resend(self, items: list["_Outgoing"], reordering: bool) -> None:
        if not items:
            return
        for item in items:
            insort(self._retry_queue, item, key=_number)
        if reordering:
            self._resent.update(item.number for item in items)
        self._wake.set()

    def _backoff(self, error: BaseException) -> bool:
        """A transient failure: delays the next publish. False if the stream has been unavailable for too long."""
        now = asyncio.get_running_loop().time()
        if not isinstance(error, _CONNECTION_ERRORS):
            if self._unavailable_since is None:
                self._unavailable_since = now
            elif now - self._unavailable_since > self._unavailable_span:
                return False
        self._failures += 1
        self._retry_after = now + min(_RETRY_DELAY * self._failures, 0.2)
        return True

    async def _send_loop(self) -> None:
        """Publishes what `append` hands over, in order, when the connection is up; what is to be published again goes
        first. A transient failure delays and repeats; a permanent one, or one that lasts too long, is kept and raised by the
        next read."""
        loop = asyncio.get_running_loop()
        while True:
            while not self._retry_queue and not self._new_queue:
                if self._failure is not None:
                    return
                self._wake.clear()
                if not self._retry_queue and not self._new_queue:
                    await self._wake.wait()
            if self._failure is not None:
                return
            await self._connected.wait()
            if self._failure is not None:
                return
            delay = self._retry_after - loop.time()
            if delay > 0:
                await asyncio.sleep(delay)
                continue
            if not self._nc.is_connected:
                # `_process_op_err` flips `_status` to RECONNECTING before `_on_disconnect` clears `_connected`:
                # do not call `publish_async` (which leaks a semaphore permit and `_publish_async_futures` entry
                # on `OutboundBufferLimitError` in nats-py 2.17) and do not stamp `first_sent` for an unsent item.
                await asyncio.sleep(0.01)
                continue
            item = self._retry_queue.pop(0) if self._retry_queue else self._new_queue.popleft()
            if item.number <= self._own_read:
                continue  # already stored and read back
            epoch = self._epoch
            self._sending = True
            was_unsent = item.first_sent is None
            try:
                now = loop.time()
                if was_unsent:
                    item.first_sent = now
                elif now - item.first_sent > self._span:
                    self._latch(BusError(
                        f"message {item.number} of this log could not be stored within {self._span:g} s of its first "
                        f"publish: published again later it could be stored twice (duplicate window {self._window:g} s)"))
                    return
                headers = {
                    _LOG_HEADER: self._id,
                    _NUMBER_HEADER: str(item.number),
                    _MSG_ID_HEADER: f"{self._id}:{item.number}",
                }
                ack = await self._js.publish_async(item.subject, item.data, headers=headers)
            except asyncio.CancelledError:
                raise
            except Exception as error:
                if was_unsent and isinstance(error, _CONNECTION_ERRORS):
                    item.first_sent = None  # refused locally before sending
                if is_transient_error(error) and self._backoff(error):
                    insort(self._retry_queue, item, key=_number)
                else:
                    self._fail(error)
            else:
                if item.number <= self._own_read:
                    ack.cancel()
                elif epoch != self._epoch:
                    ack.cancel()
                    insort(self._retry_queue, item, key=_number)
                    # `item` may have been sent on the new connection ahead of earlier items in `_retry_queue`
                    self._resent.update(
                        queued.number for queued in self._retry_queue if queued.number < item.number
                    )
                else:
                    self._inflight[ack] = item
                    self._inflight_by_num[item.number] = ack
                    ack.add_done_callback(self._acknowledged)
            finally:
                self._sending = False

    def _acknowledged(self, ack) -> None:
        item = self._inflight.pop(ack, None)
        if item is None:
            return
        if self._inflight_by_num.get(item.number) is ack:
            del self._inflight_by_num[item.number]
        if ack.cancelled() or self._stopped:
            return
        error = ack.exception()
        if error is None:
            self._failures = 0
            self._unavailable_since = None
            if item.number > self._own_read:
                self._ack_seq[item.number] = ack.result().seq
        elif item.number <= self._own_read:
            return
        elif is_transient_error(error) and self._backoff(error):
            self._resend([item], reordering=True)
        else:
            self._fail(error)

    def _latch(self, failure: BusError) -> None:
        if self._failure is None:
            self._failure = failure
            for attr in ("_disconnected", "_connected", "_wake"):
                event = getattr(self, attr, None)
                if event is not None:
                    event.set()

    def _fail(self, error: BaseException) -> None:
        failure = BusError(f"NATS did not take a message: {error.__class__.__name__}: {error}")
        failure.__cause__ = error
        self._latch(failure)

    def read_new(self, wait: float = 0.0, complete: bool = True) -> list[tuple[int, str, bytes, int | None]]:
        return self._call(self._fetch(wait, complete), self._timeout * 2 + max(0.0, wait))

    async def _wait_connected(self, remaining: float, cause: BaseException | None = None) -> None:
        """Waits for the connection to come back within `remaining` seconds, or raises `BusError`."""
        if remaining <= 0:
            if self._failure is not None:
                raise self._failure from None
            raise BusError(
                f"the connection to NATS was lost and not restored within {self._timeout:g} s"
            ) from cause
        if self._connected.is_set() and self._nc.is_reconnecting:
            await asyncio.sleep(min(0.01, remaining))
            return
        try:
            await asyncio.wait_for(self._connected.wait(), remaining)
        except TimeoutError:
            if self._failure is not None:
                raise self._failure from None
            raise BusError(
                f"the connection to NATS was lost and not restored within {self._timeout:g} s"
            ) from cause

    async def _run_until_disconnect(self, coro, timeout: float):
        """Runs a stateless request coroutine, cancelling it immediately on disconnect or `timeout`."""
        disconnected = self._disconnected
        op_task = asyncio.create_task(coro)
        disc_task = asyncio.create_task(disconnected.wait())
        try:
            done, _ = await asyncio.wait(
                (op_task, disc_task), timeout=timeout, return_when=asyncio.FIRST_COMPLETED
            )
            if op_task in done:
                return op_task.result()
            op_task.cancel()
            await asyncio.gather(op_task, return_exceptions=True)
            if disc_task in done:
                raise FetchDisconnectedError()
            raise TimeoutError()
        finally:
            if not disc_task.done():
                disc_task.cancel()
                await asyncio.gather(disc_task, return_exceptions=True)
            if not op_task.done():
                op_task.cancel()
                await asyncio.gather(op_task, return_exceptions=True)

    async def _retry_read(
        self,
        op,
        deadline: float,
        *,
        retry_timeout: bool = False,
        cancel_on_disconnect: bool = False,
    ):
        """`op(remaining)`, made again while it fails with a transient error (reads have no side effects) until `deadline`;
        during a reconnect it waits for the connection.
        - `retry_timeout`: a plain `TimeoutError` (other than `FetchDisconnectedError`, which is always retried) is a
          failure too (a request that was not answered); of a `fetch` it only says that nothing came, which the caller handles.
        - `cancel_on_disconnect`: race `op` against a disconnect event (for `nc.request`-based API calls like `consumer_info`
          and `stream_info`, whose futures in nats-py `_resp_map` are not resolved on disconnect; never for `sub.fetch`,
          which already aborts on disconnect and returns any messages already pulled)."""
        loop = asyncio.get_running_loop()
        delay = _RETRY_DELAY
        last_error: Exception | None = None
        while True:
            if self._failure is not None:
                raise self._failure
            remaining = deadline - loop.time()
            if remaining <= 0:
                if (
                    isinstance(last_error, FetchDisconnectedError)
                    or not self._connected.is_set()
                    or self._nc.is_reconnecting
                ):
                    raise BusError(
                        f"the connection to NATS was lost and not restored within {self._timeout:g} s"
                    ) from last_error
                if last_error is not None:
                    detail = f"{last_error.__class__.__name__}: {last_error}" if str(last_error) else last_error.__class__.__name__
                    raise BusError(f"NATS did not answer in time: {detail}") from last_error
                if retry_timeout:
                    raise BusError("NATS did not answer in time: TimeoutError")
                raise TimeoutError()
            if not self._connected.is_set() or self._nc.is_reconnecting:
                await self._wait_connected(remaining, last_error)
                continue
            try:
                if cancel_on_disconnect:
                    return await self._run_until_disconnect(op(remaining), remaining)
                return await op(remaining)
            except Exception as error:
                if self._failure is not None:
                    raise self._failure
                disconnected = isinstance(error, FetchDisconnectedError)
                retry = disconnected or (
                    retry_timeout if isinstance(error, TimeoutError) else is_transient_error(error)
                )
                remaining = deadline - loop.time()
                if not retry:
                    raise
                last_error = error
                if remaining <= 0:
                    if disconnected or not self._connected.is_set() or self._nc.is_reconnecting:
                        raise BusError(
                            f"the connection to NATS was lost and not restored within {self._timeout:g} s"
                        ) from error
                    detail = f"{error.__class__.__name__}: {error}" if str(error) else error.__class__.__name__
                    raise BusError(f"NATS did not answer in time: {detail}") from error
                if disconnected or not self._connected.is_set() or self._nc.is_reconnecting:
                    await self._wait_connected(remaining, error)
                else:
                    await asyncio.sleep(min(delay, remaining))
                    delay = min(delay * 2, 0.2)

    async def _fetch(self, wait: float, complete: bool) -> list[tuple[int, str, bytes, int | None]]:
        entries: list[tuple[int, str, bytes, int | None]] = []
        sub = self._sub
        loop = asyncio.get_running_loop()
        start = loop.time()
        own_deadline = start + self._timeout
        deadline = own_deadline + max(0.0, wait)
        while self._own_read < self._appended:
            # this log's own messages are on their way back: a request returns them (and what is behind them) as soon as stored
            if self._failure is not None:
                raise self._failure
            remaining = own_deadline - loop.time()
            if remaining <= 0:
                raise BusError("NATS did not return the messages this log appended in time")
            try:
                messages = await self._retry_read(
                    lambda rem: sub.fetch(_BATCH, timeout=max(0.001, min(rem, _SLICE))),
                    own_deadline,
                )
            except FetchDisconnectedError:
                raise
            except TimeoutError:
                if loop.time() < own_deadline and await self._own_message_dropped(
                    check_stream=True, deadline=own_deadline
                ):
                    raise BusError(_LIMITS_MESSAGE) from None
                continue
            if not messages:
                if loop.time() < own_deadline and await self._own_message_dropped(
                    check_stream=True, deadline=own_deadline
                ):
                    raise BusError(_LIMITS_MESSAGE)
                continue
            self._take(messages, entries)
            if self._own_read < self._appended and await self._own_message_dropped(
                check_stream=False, deadline=own_deadline
            ):
                raise BusError(_LIMITS_MESSAGE)
        if self._failure is not None:
            raise self._failure
        while complete:
            pending = (
                await self._retry_read(
                    lambda rem: self._js.consumer_info(
                        self.namespace, self._consumer, timeout=max(0.001, min(rem, _SLICE))
                    ),
                    deadline,
                    retry_timeout=True,
                    cancel_on_disconnect=True,
                )
            ).num_pending
            if pending == 0:
                if entries or wait <= 0:
                    break
                wait_end = min(deadline, loop.time() + wait)
                while True:
                    if wait_end - loop.time() <= 0:
                        break
                    try:
                        messages = await self._retry_read(
                            lambda rem: sub.fetch(
                                _BATCH,
                                timeout=max(
                                    0.001,
                                    min(
                                        rem,
                                        wait_end - loop.time() if wait_end > loop.time() else min(wait, 0.05),
                                        _SLICE,
                                    ),
                                ),
                            ),
                            deadline,
                        )
                    except FetchDisconnectedError:
                        raise
                    except TimeoutError:
                        continue
                    if not messages:
                        continue
                    self._take(messages, entries)
                    break
                break
            try:
                messages = await self._retry_read(
                    lambda rem: sub.fetch(min(pending, _BATCH), timeout=max(0.001, min(rem, _SLICE))),
                    deadline,
                )
            except FetchDisconnectedError:
                raise
            except TimeoutError:
                if loop.time() >= deadline:
                    raise BusError("NATS did not answer in time: TimeoutError") from None
                continue
            self._take(messages, entries)
        return entries

    def _take(self, messages, entries) -> None:
        prefix_length = len(self._prefix)
        for message in messages:
            headers = message.headers or {}
            own = None
            sequence = message.metadata.sequence.stream
            if headers.get(_LOG_HEADER) == self._id:
                own = int(headers[_NUMBER_HEADER])
                if own <= self._own_read:
                    raise BusError(_DUPLICATE_MESSAGE.format(number=own, window=self._window))
                self._own_read += 1
                self._ack_seq.pop(own, None)
                if own != self._own_read:
                    raise BusError(self._misplaced(self._own_read, sequence))
                self._resent.discard(own)
                self._failures = 0
                self._unavailable_since = None
                ack = self._inflight_by_num.pop(own, None)
                if ack is not None:
                    self._inflight.pop(ack, None)
                    if not ack.done():
                        ack.cancel()
                    elif not ack.cancelled():
                        ack.exception()  # mark retrieved so asyncio does not warn
            self._read_seq = sequence
            entries.append((sequence, message.subject[prefix_length:], message.data, own))

    def _misplaced(self, expected: int, sequence: int) -> str:
        """Why message `expected` of this log is not the next own one: published again behind later ones, dropped by the
        stream's limits (it was acknowledged as stored before `sequence`, or a stream sequence gap precedes `sequence`),
        or never stored before a later own message."""
        stored = self._ack_seq.get(expected)
        if expected in self._resent and (stored is None or stored > sequence):
            return _ORDER_MESSAGE.format(number=expected)
        if (stored is not None and stored < sequence) or sequence > self._read_seq + 1:
            return _LIMITS_MESSAGE
        return _ORDER_MESSAGE.format(number=expected)

    async def _own_message_dropped(self, check_stream: bool, deadline: float | None = None) -> bool:
        """Whether the next own message this log waits for was stored (acknowledged) and is gone: the stream's limits dropped
        it before it was read. Known without a request when a later message has been read; with one (`check_stream`)
        when the stream's first message is later than where it was stored."""
        stored = self._ack_seq.get(self._own_read + 1)
        if stored is None:
            return False
        if self._read_seq > stored:
            return True
        if not check_stream:
            return False
        limit = asyncio.get_running_loop().time() + self._timeout if deadline is None else deadline
        info = await self._retry_read(
            lambda rem: asyncio.wait_for(self._js.stream_info(self.namespace), max(0.001, min(rem, _SLICE))),
            limit,
            retry_timeout=True,
            cancel_on_disconnect=True,
        )
        return info.state.first_seq > stored

    def close(self) -> None:
        """Sends and waits for what was appended, deletes the consumer (and the stream, `drop_on_close`), closes the
        connection and the loop, then raises the first failure: a message the server refused or did not acknowledge, or
        a cleanup that failed. Idempotent: the second call does nothing."""
        if self._closed:
            return
        self._closed = True
        failure = None
        try:
            failure = self._call(self._shutdown(), self._timeout * 3)
        except BusError as error:
            failure = error
        finally:
            self._io.stop()
        if failure is not None:
            raise failure

    async def _shutdown(self) -> BusError | None:
        """Everything is closed whatever fails; returns the first failure instead of raising it."""
        loop = asyncio.get_running_loop()
        end = loop.time() + self._timeout
        while (self._new_queue or self._retry_queue or self._sending or self._inflight) and self._failure is None and loop.time() < end:
            await asyncio.sleep(0.002)
        failure = self._failure
        if failure is None and (self._new_queue or self._retry_queue or self._sending or self._inflight):
            failure = BusError("NATS did not acknowledge the messages this log appended before it closed")
        self._stopped = True
        self._sender.cancel()
        await asyncio.gather(self._sender, return_exceptions=True)
        reconnect_end = loop.time() + self._timeout
        while self._nc.is_reconnecting and loop.time() < reconnect_end:
            remaining = reconnect_end - loop.time()
            if self._connected.is_set():
                # `_process_op_err` set RECONNECTING before `_on_disconnect` cleared `_connected`
                await asyncio.sleep(min(0.01, remaining))
            else:
                try:
                    await asyncio.wait_for(self._connected.wait(), remaining)
                except TimeoutError:
                    break
        try:
            try:
                try:
                    await self._js.delete_consumer(self.namespace, self._consumer)
                except NotFoundError:
                    pass
                if self._drop_on_close:
                    try:
                        await self._js.delete_stream(self.namespace)
                    except NotFoundError:
                        pass
            except Exception as error:
                failure = failure or BusError(f"NATS cleanup failed: {error.__class__.__name__}: {error}")
        finally:
            try:
                await self._nc.close()
            except Exception as error:
                failure = failure or BusError(f"NATS close failed: {error.__class__.__name__}: {error}")
        return failure
