"""Tests for JetStream failure classification, Nats-Msg-Id deduplication, ordering under ack failures, and retries.

Covers:
  (a) Transient publish/read failures against a real NATS server (TCP proxy drop mid-run, server restart mid-run,
      Nats-Msg-Id deduplication and explicit duplicate_window, and reconnect budget bounded by timeout).
  (b) Permanent failures (MaxPayloadError, wrong stream config / BadRequestError) failing fast with BusError, not
      retried and not PublishFailed.
  (c) Unit-level classification of all reachable nats-py / asyncio exceptions, deterministic ordering under ack
      failures and disconnect pending-buffer clearing, and LogBus error latching.
"""
import asyncio
import json
import os
import shutil
import socket
import subprocess
import tempfile
import threading
import time
import unittest
import urllib.parse
import uuid
from collections import deque
from types import SimpleNamespace
from unittest import mock

from tests import nats_support

nats_support.require_module()

import nats  # noqa: E402
import nats.errors  # noqa: E402
import nats.js.errors  # noqa: E402
from nats.js.api import PubAck  # noqa: E402

from pluto.bus import BusError, PublishFailed, SerializingBus, Start  # noqa: E402
from pluto.bus.jetstream import (  # noqa: E402
    DEFAULT_URL,
    JetStreamLog,
    _Outgoing,
    is_transient_error,
    server_available,
)
from pluto.bus.log import LogBus  # noqa: E402
from pluto.control import phases  # noqa: E402
from pluto.control.controller import process_manager  # noqa: E402
from pluto.test_utils import test_utils  # noqa: E402
from tests.pluto_scenarios import SCENARIO_MODULES  # noqa: E402
from tests.test_pluto_examples import _run  # noqa: E402
from tests.test_pluto_phases_run import RUNS  # noqa: E402
from tests.test_pluto_zipline_oracle import ZiplinePlutoFixture  # noqa: E402

NATS_SERVER_BIN = os.environ.get("NATS_SERVER_BIN") or shutil.which("nats-server")


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class _DroppingTcpProxy:
    """Forwards TCP traffic between a local port and NATS, dropping the active connection once when triggered."""

    def __init__(self, target_host: str, target_port: int, *, drop_after_client_bytes: int | None = None) -> None:
        self._target_host = target_host
        self._target_port = target_port
        self._drop_after_client_bytes = drop_after_client_bytes
        self.port = _free_port()
        self.drops = 0
        self._client_bytes = 0
        self._stop = threading.Event()
        self._server: socket.socket | None = None
        self._active_sockets: list[socket.socket] = []
        self._handler_threads: list[threading.Thread] = []
        self._lock = threading.Lock()
        self._thread = threading.Thread(target=self._serve, daemon=True, name="test-nats-proxy")

    def start(self) -> None:
        self._server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._server.bind(("127.0.0.1", self.port))
        self._server.listen(16)
        self._server.settimeout(0.1)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._server is not None:
            try:
                self._server.close()
            except OSError:
                pass
        if self._thread.is_alive():
            self._thread.join(5)
        with self._lock:
            for sock in self._active_sockets:
                try:
                    sock.close()
                except OSError:
                    pass
            self._active_sockets.clear()
            handlers = list(self._handler_threads)
            self._handler_threads.clear()
        for handler in handlers:
            handler.join(5)

    def _serve(self) -> None:
        assert self._server is not None
        while not self._stop.is_set():
            try:
                client, _ = self._server.accept()
            except TimeoutError:
                continue
            except OSError:
                break
            handler = threading.Thread(target=self._handle, args=(client,), daemon=True)
            with self._lock:
                self._handler_threads.append(handler)
            handler.start()

    def _handle(self, client: socket.socket) -> None:
        try:
            upstream = socket.create_connection((self._target_host, self._target_port), timeout=5)
        except OSError:
            client.close()
            return
        for sock in (client, upstream):
            try:
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except OSError:
                pass
        with self._lock:
            self._active_sockets.extend((client, upstream))

        def pipe(src: socket.socket, dst: socket.socket, count_bytes: bool) -> None:
            try:
                while not self._stop.is_set():
                    data = src.recv(65536)
                    if not data:
                        break
                    if count_bytes and self._drop_after_client_bytes is not None:
                        should_drop = False
                        with self._lock:
                            if self.drops == 0:
                                self._client_bytes += len(data)
                                if self._client_bytes >= self._drop_after_client_bytes:
                                    self.drops += 1
                                    should_drop = True
                        if should_drop:
                            break
                    dst.sendall(data)
            except OSError:
                pass
            finally:
                for s in (src, dst):
                    try:
                        s.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass
                    try:
                        s.close()
                    except OSError:
                        pass

        t1 = threading.Thread(target=pipe, args=(client, upstream, True), daemon=True)
        t2 = threading.Thread(target=pipe, args=(upstream, client, False), daemon=True)
        t1.start()
        t2.start()
        t1.join()
        t2.join()


class ClassificationTests(unittest.TestCase):
    """(c) Unit-level classification of every nats-py / asyncio exception class."""

    def test_transient_errors(self):
        transient = [
            TimeoutError(),
            asyncio.TimeoutError(),
            nats.errors.TimeoutError(),
            nats.errors.FlushTimeoutError(),
            nats.js.errors.FetchTimeoutError(),
            nats.js.errors.FetchDisconnectedError(),
            nats.errors.ConnectionReconnectingError(),
            nats.errors.OutboundBufferLimitError(),
            nats.errors.StaleConnectionError(),
            nats.errors.UnexpectedEOF(),
            nats.js.errors.TooManyStalledMsgsError(),
            nats.js.errors.NoStreamResponseError(),
            nats.js.errors.ServiceUnavailableError(code=503, description="unavailable"),
            nats.js.errors.ServerError(code=500, description="server error"),
        ]
        for err in transient:
            with self.subTest(err=type(err).__name__):
                self.assertTrue(is_transient_error(err))

    def test_permanent_errors(self):
        permanent = [
            OSError("reset"),
            ConnectionResetError("reset"),
            nats.errors.ConnectionClosedError(),
            nats.errors.ConnectionDrainingError(),
            nats.errors.MaxPayloadError(),
            nats.errors.BadSubjectError(),
            nats.errors.BadHeaderError("X-Bad"),
            nats.errors.AuthorizationError(),
            nats.errors.AuthenticationExpiredError(),
            nats.errors.SecureConnRequiredError(),
            nats.errors.SecureConnWantedError(),
            nats.errors.SecureConnFailedError(),
            nats.errors.InvalidUserCredentialsError(),
            nats.errors.ProtocolError(),
            nats.errors.JsonParseError(),
            nats.js.errors.NotFoundError(code=404, description="not found"),
            nats.js.errors.BadRequestError(code=400, description="bad request"),
            nats.js.errors.ConsumerInvalidResetError(code=400, description="invalid reset"),
            nats.js.errors.APIError(code=403, description="forbidden"),
            nats.js.errors.PinIdMismatchError(code=423, description="pin mismatch"),
            nats.errors.SlowConsumerError("s", "r", 1, None),
            nats.errors.BadSubscriptionError(),
            json.JSONDecodeError("bad", "x", 0),
            ValueError("bad"),
        ]
        for err in permanent:
            with self.subTest(err=type(err).__name__):
                self.assertFalse(is_transient_error(err))

    def test_fail_always_wraps_as_plain_bus_error_preserving_cause(self):
        for cause in (
            nats.js.errors.ServiceUnavailableError(code=503, description="unavailable"),
            nats.errors.MaxPayloadError(),
        ):
            log = JetStreamLog.__new__(JetStreamLog)
            log._failure = None
            log._fail(cause)
            self.assertIsInstance(log._failure, BusError)
            self.assertNotIsInstance(log._failure, PublishFailed)
            self.assertIs(log._failure.__cause__, cause)

    def test_log_bus_latches_bus_error_and_publish_with_retry_never_retries_it(self):
        class FailingLog:
            first_position = 1
            read_calls = 0

            def append(self, topic: str, data: bytes) -> None:
                pass

            def read_new(self, wait: float = 0.0, complete: bool = True):
                self.read_calls += 1
                raise BusError("NATS did not take a message: ServiceUnavailableError: unavailable")

            def close(self) -> None:
                pass

        log = FailingLog()
        bus = LogBus(log)
        bus.publish("t", b"1", type="t", logical_ts=0, producer_id="p")

        with self.assertRaises(BusError) as first:
            bus.run_until_idle()
        self.assertNotIsInstance(first.exception, PublishFailed)
        self.assertEqual(log.read_calls, 1)

        # LogBus latches the failure: subsequent calls fail immediately without calling the log again,
        # and publish_with_retry does not retry a BusError (only PublishFailed).
        publish_calls = 0
        orig_publish = bus.publish

        def counting_publish(*args, **kwargs):
            nonlocal publish_calls
            publish_calls += 1
            return orig_publish(*args, **kwargs)

        with mock.patch.object(bus, "publish", side_effect=counting_publish):
            with self.assertRaises(BusError) as second:
                phases.publish_with_retry(
                    bus, "t", b"2", msg_id="m-2", type="t", logical_ts=1, producer_id="p"
                )
        self.assertIs(second.exception, first.exception)
        self.assertEqual(publish_calls, 1)
        self.assertEqual(log.read_calls, 1)

    def test_a_publish_interrupted_after_its_append_still_closes_the_log(self):
        """Ctrl-C between the append and the receipt's bookkeeping: closing the bus fails with a `BusError` and still
        closes the log (with JetStream: deletes the stream of the run)."""
        class InterruptedLog:
            first_position = 1
            closed = False

            def __init__(self) -> None:
                self.appended = []

            def append(self, topic: str, data: bytes) -> None:
                self.appended.append((topic, data))
                raise KeyboardInterrupt  # the message was sent; the interrupt arrives before publish returns

            def read_new(self, wait: float = 0.0, complete: bool = True):
                appended, self.appended = self.appended, []
                return [(1, topic, data, 1) for topic, data in appended]

            def close(self) -> None:
                self.closed = True

        log = InterruptedLog()
        bus = LogBus(log)
        with self.assertRaises(KeyboardInterrupt):
            bus.publish("t", b"1", type="t", logical_ts=0, producer_id="p")

        with self.assertRaises(BusError) as raised:
            bus.close()
        self.assertTrue(log.closed)
        self.assertIn("the end of the log could not be read", str(raised.exception))


class _StubBroker:
    """In-memory stand-in for a JetStream stream + pull consumer + nats Client for deterministic unit tests."""

    def __init__(self) -> None:
        self.stream: list[SimpleNamespace] = []
        self.seen_ids: dict[str, int] = {}
        self.cursor = 0
        self.nc = SimpleNamespace(
            _pending=[],
            _pending_data_size=0,
            is_connected=True,
            is_reconnecting=False,
            is_closed=False,
            last_error=None,
            close=mock.AsyncMock(),
        )

    def store(self, subject: str, data: bytes, headers: dict[str, str]) -> PubAck:
        msg_id = headers.get("Nats-Msg-Id")
        if msg_id is not None and msg_id in self.seen_ids:
            return PubAck(stream="stubns", seq=self.seen_ids[msg_id], duplicate=True)
        seq = len(self.stream) + 1
        msg = SimpleNamespace(
            subject=subject,
            data=data,
            headers=dict(headers),
            metadata=SimpleNamespace(sequence=SimpleNamespace(stream=seq)),
        )
        self.stream.append(msg)
        if msg_id is not None:
            self.seen_ids[msg_id] = seq
        return PubAck(stream="stubns", seq=seq, duplicate=False)

    async def fetch(self, batch: int, timeout: float = 1.0):
        if self.cursor < len(self.stream):
            end = min(len(self.stream), self.cursor + batch)
            msgs = self.stream[self.cursor : end]
            self.cursor = end
            return msgs
        await asyncio.sleep(0.01)
        raise TimeoutError()

    async def consumer_info(self, stream: str, consumer: str, timeout: float | None = None):
        return SimpleNamespace(num_pending=len(self.stream) - self.cursor)

    async def stream_info(self, namespace: str):
        return SimpleNamespace(state=SimpleNamespace(first_seq=1 if self.stream else 0))


def _make_stub_log(broker: _StubBroker, publish_async, *, timeout: float = 2.0) -> JetStreamLog:
    log = JetStreamLog.__new__(JetStreamLog)
    log.namespace = "stubns"
    log._prefix = "stubns."
    log._consumer = "stub-consumer"
    log._id = "log123456789"
    log._drop_on_close = False
    log._timeout = timeout
    log._window = max(120.0, 4 * timeout)
    log._span = min(2 * timeout, log._window / 2)
    log._unavailable_span = min(timeout, 5.0)
    log._appended = 0
    log._own_read = 0
    log._failure = None
    log._closed = False
    log._new_queue = deque()
    log._retry_queue = []
    log._inflight = {}
    log._inflight_by_num = {}
    log._resent = set()
    log._wake = asyncio.Event()
    log._connected = asyncio.Event()
    log._connected.set()
    log._disconnected = asyncio.Event()
    log._sending = False
    log._stopped = False
    log._epoch = 0
    log._retry_after = 0.0
    log._failures = 0
    log._unavailable_since = None
    log._ack_seq = {}
    log._read_seq = 0
    log._nc = broker.nc
    log._js = SimpleNamespace(
        publish_async=publish_async,
        stream_info=broker.stream_info,
        consumer_info=broker.consumer_info,
        delete_consumer=mock.AsyncMock(),
        delete_stream=mock.AsyncMock(),
    )
    log._sub = SimpleNamespace(fetch=broker.fetch)
    return log

class JetStreamOrderAndDisconnectUnitTests(unittest.TestCase):
    """Deterministic unit tests for ordering under async ack failures, disconnect pending buffer, and _on_error."""

    def test_async_ack_failure_with_later_message_stored_raises_order_error(self):
        async def run():
            broker = _StubBroker()
            attempts: dict[int, int] = {}

            async def publish_async(subject, data, headers=None):
                num = int(headers["Pluto-N"])
                attempts[num] = attempts.get(num, 0) + 1
                fut = asyncio.get_running_loop().create_future()
                if num == 1 and attempts[num] == 1:
                    # N's ack fails asynchronously (not stored) while N+1 is in flight and succeeds.
                    asyncio.get_running_loop().call_soon(fut.set_exception, nats.js.errors.NoStreamResponseError())
                else:
                    ack = broker.store(subject, data, headers)
                    asyncio.get_running_loop().call_soon(fut.set_result, ack)
                return fut

            log = _make_stub_log(broker, publish_async)
            sender = asyncio.create_task(log._send_loop())
            try:
                for topic, data in (("a", b"1"), ("b", b"2")):
                    log._appended += 1
                    log._enqueue(_Outgoing(log._prefix + topic, data, log._appended))

                # Wait until N+1 is stored at seq 1 and the retried N is stored behind it at seq 2.
                while len(broker.stream) < 2 or 1 not in log._ack_seq:
                    await asyncio.sleep(0.005)

                with self.assertRaises(BusError) as ctx:
                    await log._fetch(0.0, False)
            finally:
                log._stopped = True
                sender.cancel()
                await asyncio.gather(sender, return_exceptions=True)

            msg = str(ctx.exception)
            self.assertIn("message 1", msg)
            self.assertIn("stored after messages that were appended after it", msg)
            self.assertNotIn("stream's limits", msg)
            self.assertEqual([int(m.headers["Pluto-N"]) for m in broker.stream], [2, 1])

        asyncio.run(run())

    def test_on_error_503_with_later_message_stored_raises_order_error(self):
        """Matches nats-py 2.17: APIError from _handle_async_reply arrives at error_cb instead of the future."""
        async def run():
            broker = _StubBroker()
            attempts: dict[int, int] = {}

            async def publish_async(subject, data, headers=None):
                num = int(headers["Pluto-N"])
                attempts[num] = attempts.get(num, 0) + 1
                fut = asyncio.get_running_loop().create_future()
                if num == 1 and attempts[num] == 1:
                    # Leave future unresolved; nats-py 2.17 raises 503 into error_cb instead.
                    asyncio.get_running_loop().create_task(
                        log._on_error(nats.js.errors.ServiceUnavailableError(code=503, description="unavailable"))
                    )
                else:
                    ack = broker.store(subject, data, headers)
                    fut.set_result(ack)
                return fut

            log = _make_stub_log(broker, publish_async)
            sender = asyncio.create_task(log._send_loop())
            try:
                for topic, data in (("a", b"1"), ("b", b"2")):
                    log._appended += 1
                    log._enqueue(_Outgoing(log._prefix + topic, data, log._appended))

                with self.assertRaises(BusError) as ctx:
                    await log._fetch(0.0, False)
            finally:
                log._stopped = True
                sender.cancel()
                await asyncio.gather(sender, return_exceptions=True)

            msg = str(ctx.exception)
            self.assertIn("message 1", msg)
            self.assertIn("stored after messages that were appended after it", msg)
            self.assertNotIn("stream's limits", msg)

        asyncio.run(run())

    def test_transient_ack_failures_preserving_order_recover_cleanly(self):
        async def run():
            broker = _StubBroker()
            attempts: dict[int, int] = {}

            async def publish_async(subject, data, headers=None):
                num = int(headers["Pluto-N"])
                attempts[num] = attempts.get(num, 0) + 1
                fut = asyncio.get_running_loop().create_future()
                if attempts[num] == 1:
                    asyncio.get_running_loop().call_soon(fut.set_exception, nats.js.errors.NoStreamResponseError())
                else:
                    ack = broker.store(subject, data, headers)
                    asyncio.get_running_loop().call_soon(fut.set_result, ack)
                return fut

            log = _make_stub_log(broker, publish_async)
            sender = asyncio.create_task(log._send_loop())
            try:
                for topic, data in (("a", b"1"), ("b", b"2")):
                    log._appended += 1
                    log._enqueue(_Outgoing(log._prefix + topic, data, log._appended))

                entries = await log._fetch(0.0, False)
            finally:
                log._stopped = True
                sender.cancel()
                await asyncio.gather(sender, return_exceptions=True)

            self.assertEqual(entries, [(1, "a", b"1", 1), (2, "b", b"2", 2)])

        asyncio.run(run())

    def test_disconnect_clears_pending_buffer_and_preserves_order_with_dedup(self):
        """Message 1 stored (ack lost), 2 lost on wire, 3 still in nc._pending: disconnect clears _pending,
        requeues 1..3 in append order, server deduplicates 1 and stores 2 then 3 with zero loss or reordering."""
        async def run():
            broker = _StubBroker()
            disconnected = False
            sent_headers: list[dict[str, str]] = []

            async def publish_async(subject, data, headers=None):
                num = int(headers["Pluto-N"])
                sent_headers.append(dict(headers))
                fut = asyncio.get_running_loop().create_future()
                if not disconnected:
                    if num == 1:
                        # Stored on server, but PubAck is lost before disconnect.
                        broker.store(subject, data, headers)
                    elif num == 2:
                        # Written to socket, lost on wire (not stored).
                        pass
                    elif num == 3:
                        # Still sitting in nats-py's _pending buffer when disconnect happens.
                        broker.nc._pending.append(b"HPUB stubns.c ...")
                        broker.nc._pending_data_size += len(broker.nc._pending[-1])
                    return fut
                ack = broker.store(subject, data, headers)
                asyncio.get_running_loop().call_soon(fut.set_result, ack)
                return fut

            log = _make_stub_log(broker, publish_async)
            sender = asyncio.create_task(log._send_loop())
            try:
                for topic, data in (("a", b"1"), ("b", b"2"), ("c", b"3")):
                    log._appended += 1
                    log._enqueue(_Outgoing(log._prefix + topic, data, log._appended))

                while len(log._inflight) < 3:
                    await asyncio.sleep(0.005)

                self.assertEqual(len(broker.stream), 1)
                self.assertEqual(len(broker.nc._pending), 1)

                disconnected = True
                broker.nc.is_connected = False
                broker.nc.is_reconnecting = True
                await log._on_disconnect()
                self.assertEqual(broker.nc._pending, [])
                self.assertEqual(broker.nc._pending_data_size, 0)
                self.assertEqual([item.number for item in log._retry_queue], [1, 2, 3])

                broker.nc.is_connected = True
                broker.nc.is_reconnecting = False
                await log._on_reconnect()
                while len(broker.stream) < 3:
                    await asyncio.sleep(0.005)
                entries = await log._fetch(0.0, False)
            finally:
                log._stopped = True
                sender.cancel()
                await asyncio.gather(sender, return_exceptions=True)

            self.assertEqual(entries, [(1, "a", b"1", 1), (2, "b", b"2", 2), (3, "c", b"3", 3)])
            self.assertEqual(len(broker.stream), 3)
            # Every append carried Nats-Msg-Id = <log id>:<number>, identical across retries.
            self.assertEqual(
                [h["Nats-Msg-Id"] for h in sent_headers],
                [f"{log._id}:1", f"{log._id}:2", f"{log._id}:3", f"{log._id}:1", f"{log._id}:2", f"{log._id}:3"],
            )

        asyncio.run(run())

    def test_on_error_permanent_errors_fail_fast(self):
        async def run():
            for err in (
                nats.js.errors.BadRequestError(code=400, description="bad"),
                nats.js.errors.NotFoundError(code=404, description="missing"),
                json.JSONDecodeError("malformed", "x", 0),
                nats.errors.SlowConsumerError("s", "r", 1, None),
                nats.errors.Error('nats: Permissions Violation for Publish to "stubns.a"'),
                nats.errors.Error('nats: permissions violation for publish to "stubns.a"'),
            ):
                with self.subTest(err=f"{type(err).__name__}({err})"):
                    broker = _StubBroker()
                    log = _make_stub_log(broker, mock.AsyncMock())
                    await log._on_error(err)
                    self.assertIsInstance(log._failure, BusError)
                    self.assertIs(log._failure.__cause__, err)
                    if isinstance(err, nats.errors.SlowConsumerError):
                        self.assertIn("slow consumer", str(log._failure))
                        self.assertNotIn("did not take a message", str(log._failure))

        asyncio.run(run())

    def test_send_loop_waits_while_not_is_connected_without_calling_publish_async_or_stamping_first_sent(self):
        """M1: while nc.is_connected is False before _on_disconnect runs, do not call publish_async or stamp first_sent."""
        async def run():
            broker = _StubBroker()
            broker.nc.is_connected = False
            broker.nc.is_reconnecting = True
            calls = 0

            async def publish_async(subject, data, headers=None):
                nonlocal calls
                calls += 1
                fut = asyncio.get_running_loop().create_future()
                fut.set_result(broker.store(subject, data, headers))
                return fut

            log = _make_stub_log(broker, publish_async)
            # Note: log._connected is still set, simulating _process_op_err before _on_disconnect ran.
            item = _Outgoing(log._prefix + "a", b"1", 1)
            log._appended = 1
            log._enqueue(item)
            sender = asyncio.create_task(log._send_loop())
            try:
                await asyncio.sleep(0.05)
                self.assertEqual(calls, 0)
                self.assertIsNone(item.first_sent)

                await log._on_disconnect()
                broker.nc.is_connected = True
                broker.nc.is_reconnecting = False
                await log._on_reconnect()
                entries = await log._fetch(0.0, False)
            finally:
                log._stopped = True
                sender.cancel()
                await asyncio.gather(sender, return_exceptions=True)

            self.assertEqual(calls, 1)
            self.assertIsNotNone(item.first_sent)
            self.assertEqual(entries, [(1, "a", b"1", 1)])

        asyncio.run(run())

    def test_span_cutoff_refuses_republish_past_half_duplicate_window(self):
        """M7: once first_sent is older than _span, _send_loop latches BusError instead of republishing."""
        async def run():
            broker = _StubBroker()
            publish_async = mock.AsyncMock()
            log = _make_stub_log(broker, publish_async, timeout=0.5)
            log._window = 2.0
            log._span = 1.0
            loop = asyncio.get_running_loop()
            item = _Outgoing(log._prefix + "a", b"1", 1, first_sent=loop.time() - 2.0)
            log._appended = 1
            log._retry_queue.append(item)
            log._wake.set()

            await log._send_loop()

            publish_async.assert_not_awaited()
            self.assertIsInstance(log._failure, BusError)
            self.assertIn("could not be stored within 1 s", str(log._failure))
            self.assertIn("duplicate window 2 s", str(log._failure))

        asyncio.run(run())

    def test_duplicate_own_message_in_stream_raises_duplicate_message(self):
        """M7: reading an own message number twice raises BusError with _DUPLICATE_MESSAGE."""
        async def run():
            broker = _StubBroker()
            log = _make_stub_log(broker, mock.AsyncMock())
            log._window = 120.0
            log._appended = 1
            headers = {"Pluto-Log": log._id, "Pluto-N": "1"}
            msg1 = SimpleNamespace(
                subject="stubns.a",
                data=b"1",
                headers=headers,
                metadata=SimpleNamespace(sequence=SimpleNamespace(stream=1)),
            )
            msg2 = SimpleNamespace(
                subject="stubns.a",
                data=b"1",
                headers=headers,
                metadata=SimpleNamespace(sequence=SimpleNamespace(stream=2)),
            )
            with self.assertRaises(BusError) as ctx:
                log._take([msg1, msg2], [])
            self.assertIn("message 1 of this log is in the stream twice", str(ctx.exception))
            self.assertIn("duplicate window 120 s", str(ctx.exception))

        asyncio.run(run())

    def test_unavailable_span_exhaustion_latches_bus_error(self):
        """M7: repeated stream-unavailable errors past _unavailable_span latch BusError."""
        async def run():
            broker = _StubBroker()
            attempts = 0

            async def publish_async(subject, data, headers=None):
                nonlocal attempts
                attempts += 1
                fut = asyncio.get_running_loop().create_future()
                fut.set_exception(nats.js.errors.NoStreamResponseError())
                return fut

            log = _make_stub_log(broker, publish_async, timeout=0.15)
            log._unavailable_span = 0.12
            log._appended = 1
            log._enqueue(_Outgoing(log._prefix + "a", b"1", 1))

            sender = asyncio.create_task(log._send_loop())
            try:
                await asyncio.wait_for(sender, timeout=2.0)
            finally:
                if not sender.done():
                    sender.cancel()
                    await asyncio.gather(sender, return_exceptions=True)

            self.assertGreaterEqual(attempts, 2)
            self.assertIsInstance(log._failure, BusError)
            self.assertIsInstance(log._failure.__cause__, nats.js.errors.NoStreamResponseError)

        asyncio.run(run())

    def test_epoch_guard_requeues_and_marks_earlier_items_as_resent(self):
        """M6 + M7: publish_async suspended across a disconnect/reconnect cancels ack, requeues, and marks earlier items resent."""
        async def run():
            broker = _StubBroker()
            suspended = asyncio.Event()
            release = asyncio.Event()
            returned_futs: list[asyncio.Future] = []

            async def publish_async(subject, data, headers=None):
                num = int(headers["Pluto-N"])
                fut = asyncio.get_running_loop().create_future()
                returned_futs.append(fut)
                if num == 2 and len(returned_futs) == 1:
                    suspended.set()
                    await release.wait()
                return fut

            log = _make_stub_log(broker, publish_async)
            # Message 1 is already in _retry_queue; message 2 starts publish_async and suspends across disconnect.
            item1 = _Outgoing(log._prefix + "a", b"1", 1)
            item2 = _Outgoing(log._prefix + "b", b"2", 2)
            log._appended = 2
            log._enqueue(item2)
            sender = asyncio.create_task(log._send_loop())
            try:
                await asyncio.wait_for(suspended.wait(), timeout=1.0)
                # Disconnect happens while publish_async(item2) is suspended; item1 is placed in _retry_queue.
                await log._on_disconnect()
                log._retry_queue.append(item1)
                await log._on_reconnect()
                # Prevent _send_loop from immediately resending after handling the epoch mismatch.
                log._connected.clear()
                release.set()
                await asyncio.sleep(0.02)

                self.assertTrue(returned_futs[0].cancelled())
                self.assertEqual([i.number for i in log._retry_queue], [1, 2])
                self.assertIn(1, log._resent)
                self.assertEqual(log._inflight, {})
                self.assertEqual(log._inflight_by_num, {})
            finally:
                log._stopped = True
                sender.cancel()
                await asyncio.gather(sender, return_exceptions=True)

        asyncio.run(run())

    def test_misplaced_reports_order_error_when_fetch_beats_error_reply(self):
        """M6: when expected message was never acknowledged (stored is None), report _ORDER_MESSAGE even if not in _resent."""
        broker = _StubBroker()
        log = _make_stub_log(broker, mock.AsyncMock())
        log._appended = 2
        msg2 = SimpleNamespace(
            subject="stubns.b",
            data=b"2",
            headers={"Pluto-Log": log._id, "Pluto-N": "2"},
            metadata=SimpleNamespace(sequence=SimpleNamespace(stream=1)),
        )
        with self.assertRaises(BusError) as ctx:
            log._take([msg2], [])
        self.assertIn("message 1", str(ctx.exception))
        self.assertIn("stored after messages that were appended after it", str(ctx.exception))
        self.assertNotIn("stream's limits", str(ctx.exception))

    def test_misplaced_uses_sequence_gap_and_resent_to_distinguish_limits_from_order(self):
        """N4: sequence gap with stored=None -> _LIMITS_MESSAGE; no gap -> _ORDER_MESSAGE; _resent -> _ORDER_MESSAGE."""
        # Case 1: stream limits dropped msg 1..15 before fetch, and fetch beat PubAck (stored is None, gap 16 > 0+1).
        broker = _StubBroker()
        log = _make_stub_log(broker, mock.AsyncMock())
        log._appended = 16
        msg16 = SimpleNamespace(
            subject="stubns.b",
            data=b"16",
            headers={"Pluto-Log": log._id, "Pluto-N": "16"},
            metadata=SimpleNamespace(sequence=SimpleNamespace(stream=16)),
        )
        with self.assertRaises(BusError) as ctx1:
            log._take([msg16], [])
        self.assertIn("stream's limits", str(ctx1.exception))
        self.assertNotIn("stored after messages", str(ctx1.exception))

        # Case 2: expected is in _resent -> _ORDER_MESSAGE even if an earlier retention gap preceded sequence.
        broker2 = _StubBroker()
        log2 = _make_stub_log(broker2, mock.AsyncMock())
        log2._appended = 2
        log2._resent.add(1)
        msg2_gap = SimpleNamespace(
            subject="stubns.b",
            data=b"2",
            headers={"Pluto-Log": log2._id, "Pluto-N": "2"},
            metadata=SimpleNamespace(sequence=SimpleNamespace(stream=5)),
        )
        with self.assertRaises(BusError) as ctx2:
            log2._take([msg2_gap], [])
        self.assertIn("message 1", str(ctx2.exception))
        self.assertIn("stored after messages that were appended after it", str(ctx2.exception))
        self.assertNotIn("stream's limits", str(ctx2.exception))

        # Case 3: expected was in _resent AND stored earlier (stored < sequence) -> _LIMITS_MESSAGE.
        broker3 = _StubBroker()
        log3 = _make_stub_log(broker3, mock.AsyncMock())
        log3._appended = 2
        log3._resent.add(1)
        log3._ack_seq[1] = 2
        msg2_after = SimpleNamespace(
            subject="stubns.b",
            data=b"2",
            headers={"Pluto-Log": log3._id, "Pluto-N": "2"},
            metadata=SimpleNamespace(sequence=SimpleNamespace(stream=5)),
        )
        with self.assertRaises(BusError) as ctx3:
            log3._take([msg2_after], [])
        self.assertIn("stream's limits", str(ctx3.exception))

    def test_take_retires_own_message_from_inflight_and_late_ack_does_not_leak_ack_seq(self):
        """M3: _take cancels pending ack and clears _inflight; late _acknowledged does not populate _ack_seq."""
        async def run():
            broker = _StubBroker()
            log = _make_stub_log(broker, mock.AsyncMock(), timeout=1.0)
            log._sender = asyncio.create_task(asyncio.sleep(10))
            loop = asyncio.get_running_loop()

            # Case 1: msg 1 has an unresolved ack in _inflight; _take reads msg 1 back and retires it.
            item1 = _Outgoing(log._prefix + "a", b"1", 1)
            ack1 = loop.create_future()
            log._appended = 1
            log._inflight[ack1] = item1
            log._inflight_by_num[1] = ack1
            ack1.add_done_callback(log._acknowledged)
            broker.store(item1.subject, item1.data, {"Pluto-Log": log._id, "Pluto-N": "1", "Nats-Msg-Id": f"{log._id}:1"})

            entries = await log._fetch(0.0, False)
            self.assertEqual(entries, [(1, "a", b"1", 1)])
            self.assertTrue(ack1.cancelled())
            self.assertEqual(log._inflight, {})
            self.assertEqual(log._inflight_by_num, {})

            # Case 2: msg 2's fetch beats its PubAck callback -> _acknowledged must not leak into _ack_seq.
            item2 = _Outgoing(log._prefix + "b", b"2", 2)
            ack2 = loop.create_future()
            log._appended = 2
            log._inflight[ack2] = item2
            log._inflight_by_num[2] = ack2
            pub_ack2 = broker.store(
                item2.subject, item2.data, {"Pluto-Log": log._id, "Pluto-N": "2", "Nats-Msg-Id": f"{log._id}:2"}
            )
            entries2 = await log._fetch(0.0, False)
            self.assertEqual(entries2, [(2, "b", b"2", 2)])
            # Even if an ack callback runs after _take already read msg 2 (e.g. ack completed before _take), no leak:
            late_ack = loop.create_future()
            late_ack.set_result(pub_ack2)
            log._inflight[late_ack] = item2
            log._acknowledged(late_ack)
            self.assertNotIn(2, log._ack_seq)

            # _shutdown completes promptly without waiting for timeout since _inflight is empty.
            started = loop.time()
            failure = await log._shutdown()
            self.assertIsNone(failure)
            self.assertLess(loop.time() - started, 0.5)

        asyncio.run(run())

    def test_take_retiring_ack_resets_failure_state_and_retrieves_done_exception(self):
        """N3: _take resets _failures/_unavailable_since and retrieves any already-set exception on retired ack."""
        async def run():
            loop = asyncio.get_running_loop()
            unretrieved: list[dict] = []
            orig_handler = loop.get_exception_handler()
            loop.set_exception_handler(lambda _loop, context: unretrieved.append(context))
            try:
                broker = _StubBroker()
                log = _make_stub_log(broker, mock.AsyncMock(), timeout=1.0)
                log._failures = 4
                log._unavailable_since = loop.time() - 100.0
                item1 = _Outgoing(log._prefix + "a", b"1", 1)
                ack1 = loop.create_future()
                ack1.set_exception(nats.js.errors.NoStreamResponseError())
                log._appended = 1
                log._inflight[ack1] = item1
                log._inflight_by_num[1] = ack1
                broker.store(
                    item1.subject,
                    item1.data,
                    {"Pluto-Log": log._id, "Pluto-N": "1", "Nats-Msg-Id": f"{log._id}:1"},
                )

                entries = await log._fetch(0.0, False)
                self.assertEqual(entries, [(1, "a", b"1", 1)])
                self.assertEqual(log._failures, 0)
                self.assertIsNone(log._unavailable_since)
                self.assertEqual(log._inflight, {})
                self.assertEqual(log._inflight_by_num, {})

                del ack1
                import gc
                gc.collect()
                await asyncio.sleep(0)
                self.assertEqual(unretrieved, [])
            finally:
                loop.set_exception_handler(orig_handler)

        asyncio.run(run())

    def test_poll_wait_exhausted_503_raises_bus_error_not_empty(self):
        """N2: exhausted 503/500 in poll(wait>0) raises BusError preserving cause instead of returning []."""
        async def run():
            broker = _StubBroker()
            log = _make_stub_log(broker, mock.AsyncMock(), timeout=0.15)

            async def always_503(batch, timeout=1.0):
                raise nats.js.errors.ServiceUnavailableError(code=503, description="unavailable")

            log._sub.fetch = always_503

            with self.assertRaises(BusError) as ctx:
                await log._fetch(0.05, True)
            self.assertIsInstance(ctx.exception.__cause__, nats.js.errors.ServiceUnavailableError)
            self.assertIn("ServiceUnavailableError", str(ctx.exception))

        asyncio.run(run())

    def test_retry_read_retries_transient_errors_and_succeeds(self):
        """M7: _retry_read retries FetchDisconnectedError, OutboundBufferLimitError, and ServiceUnavailableError."""
        async def run():
            for err in (
                nats.js.errors.FetchDisconnectedError(),
                nats.errors.OutboundBufferLimitError(),
                nats.js.errors.ServiceUnavailableError(code=503, description="unavailable"),
            ):
                with self.subTest(err=type(err).__name__):
                    broker = _StubBroker()
                    log = _make_stub_log(broker, mock.AsyncMock(), timeout=1.0)
                    attempts = 0

                    async def op(remaining):
                        nonlocal attempts
                        attempts += 1
                        if attempts == 1:
                            raise err
                        return "ok"

                    deadline = asyncio.get_running_loop().time() + 1.0
                    result = await log._retry_read(op, deadline)
                    self.assertEqual(result, "ok")
                    self.assertEqual(attempts, 2)

        asyncio.run(run())

    def test_stranded_consumer_info_and_stream_info_abandoned_on_disconnect_and_retried(self):
        """H1: consumer_info/stream_info stranded by a disconnect are cancelled at once and retried after reconnect."""
        async def run():
            broker = _StubBroker()
            log = _make_stub_log(broker, mock.AsyncMock(), timeout=5.0)
            info_calls = 0
            first_cancelled = False

            async def slow_then_fast_consumer_info(stream, consumer, timeout=None):
                nonlocal info_calls, first_cancelled
                info_calls += 1
                if info_calls == 1:
                    try:
                        await asyncio.sleep(30.0)
                    except asyncio.CancelledError:
                        first_cancelled = True
                        raise
                return SimpleNamespace(num_pending=0)

            log._js.consumer_info = slow_then_fast_consumer_info

            async def trigger_blip():
                await asyncio.sleep(0.03)
                broker.nc.is_connected = False
                broker.nc.is_reconnecting = True
                await log._on_disconnect()
                await asyncio.sleep(0.03)
                broker.nc.is_connected = True
                broker.nc.is_reconnecting = False
                await log._on_reconnect()

            started = asyncio.get_running_loop().time()
            blip = asyncio.create_task(trigger_blip())
            entries = await log._fetch(0.0, True)
            await blip
            elapsed = asyncio.get_running_loop().time() - started

            self.assertEqual(entries, [])
            self.assertTrue(first_cancelled)
            self.assertEqual(info_calls, 2)
            self.assertLess(elapsed, 1.0)

            # Also verify stranded stream_info in _own_message_dropped:
            stream_calls = 0
            stream_cancelled = False

            async def slow_then_fast_stream_info(namespace):
                nonlocal stream_calls, stream_cancelled
                stream_calls += 1
                if stream_calls == 1:
                    try:
                        await asyncio.sleep(30.0)
                    except asyncio.CancelledError:
                        stream_cancelled = True
                        raise
                return SimpleNamespace(state=SimpleNamespace(first_seq=5))

            log._js.stream_info = slow_then_fast_stream_info
            log._ack_seq[1] = 2
            started = asyncio.get_running_loop().time()
            blip2 = asyncio.create_task(trigger_blip())
            dropped = await log._own_message_dropped(check_stream=True)
            await blip2
            elapsed = asyncio.get_running_loop().time() - started

            self.assertTrue(dropped)
            self.assertTrue(stream_cancelled)
            self.assertEqual(stream_calls, 2)
            self.assertLess(elapsed, 1.0)

        asyncio.run(run())

    def test_retry_read_and_fetch_bound_every_attempt_by_remaining_deadline(self):
        """H2: each read attempt gets timeout <= min(remaining, _SLICE) and overall _fetch does not overrun deadline."""
        async def run():
            broker = _StubBroker()
            log = _make_stub_log(broker, mock.AsyncMock(), timeout=0.25)
            seen_timeouts: list[float] = []

            async def slow_consumer_info(stream, consumer, timeout=None):
                seen_timeouts.append(timeout)
                await asyncio.sleep(min(timeout, 0.08))
                raise TimeoutError()

            log._js.consumer_info = slow_consumer_info
            started = asyncio.get_running_loop().time()
            with self.assertRaises(BusError):
                await log._fetch(0.0, True)
            elapsed = asyncio.get_running_loop().time() - started

            self.assertGreaterEqual(len(seen_timeouts), 2)
            for t in seen_timeouts:
                self.assertLessEqual(t, 0.26)
            self.assertLess(seen_timeouts[-1], seen_timeouts[0])
            self.assertLess(elapsed, 0.6)

        asyncio.run(run())

    def test_fetch_disconnected_error_exhausted_is_not_swallowed(self):
        """M2: exhausted FetchDisconnectedError raises BusError in both wait>0 poll and own-message loop."""
        async def run():
            broker = _StubBroker()
            log = _make_stub_log(broker, mock.AsyncMock(), timeout=0.15)

            async def always_disconnected(batch, timeout=1.0):
                await asyncio.sleep(0.03)
                raise nats.js.errors.FetchDisconnectedError()

            log._sub.fetch = always_disconnected

            # Case 1: complete=True, pending=0, wait>0 (poll)
            with self.assertRaises(BusError):
                await log._fetch(0.05, True)

            # Case 2: own-message loop must not swallow FetchDisconnectedError or call stream_info post-deadline
            stream_info_mock = mock.AsyncMock()
            log._js.stream_info = stream_info_mock
            log._appended = 1
            log._ack_seq[1] = 1
            with self.assertRaises(BusError):
                await log._fetch(0.0, False)
            stream_info_mock.assert_not_awaited()

        asyncio.run(run())

    def test_open_fails_loudly_when_nats_client_lacks_pending_internals(self):
        """M4: _open verifies _pending (list) and _pending_data_size (int) and raises BusError naming nats-py."""
        fake_nc = SimpleNamespace(close=mock.AsyncMock(), jetstream=mock.Mock())
        with mock.patch("pluto.bus.jetstream.server_available", return_value=True):
            with mock.patch("nats.connect", new=mock.AsyncMock(return_value=fake_nc)):
                with self.assertRaises(BusError) as ctx:
                    JetStreamLog(url="nats://127.0.0.1:4222")
        self.assertIn("nats-py", str(ctx.exception))
        self.assertIn("_pending", str(ctx.exception))
        fake_nc.close.assert_awaited_once()

    def test_shutdown_waits_while_is_reconnecting_and_deletes_stream_after_consumer_not_found(self):
        """L1: _shutdown waits through is_reconnecting even before _on_disconnect, and deletes stream if consumer is 404."""
        async def run():
            broker = _StubBroker()
            log = _make_stub_log(broker, mock.AsyncMock(), timeout=2.0)
            log._drop_on_close = True
            log._sender = asyncio.create_task(asyncio.sleep(10))
            # Simulate is_reconnecting=True while _connected is still set
            broker.nc.is_reconnecting = True
            broker.nc.is_connected = False
            reconnected = False

            async def finish_reconnect():
                nonlocal reconnected
                await asyncio.sleep(0.02)
                await log._on_disconnect()
                await asyncio.sleep(0.02)
                broker.nc.is_reconnecting = False
                broker.nc.is_connected = True
                reconnected = True
                await log._on_reconnect()

            async def missing_consumer(stream, consumer):
                self.assertTrue(reconnected)
                raise nats.js.errors.NotFoundError(code=404, description="consumer not found")

            log._js.delete_consumer = missing_consumer
            task = asyncio.create_task(finish_reconnect())
            failure = await log._shutdown()
            await task

            self.assertIsNone(failure)
            log._js.delete_stream.assert_awaited_once_with("stubns")
            broker.nc.close.assert_awaited_once()

        asyncio.run(run())

@nats_support.needs_server
class JetStreamPermanentFailureTests(unittest.TestCase):
    """(b) Permanent failures fail fast with BusError, not 10 retries."""

    def test_max_payload_fails_fast_with_bus_error_not_retried(self):
        log = JetStreamLog(drop_on_close=True)
        bus = LogBus(log)
        def cleanup():
            try:
                bus.close()
            except BusError:
                pass

        self.addCleanup(cleanup)

        calls = 0
        orig_publish_async = log._js.publish_async

        async def counting_publish_async(*args, **kwargs):
            nonlocal calls
            calls += 1
            return await orig_publish_async(*args, **kwargs)

        with mock.patch.object(log._js, "publish_async", side_effect=counting_publish_async):
            bus.publish("t", b"x" * (2 * 1024 * 1024), type="t", logical_ts=0, producer_id="p")
            with self.assertRaises(BusError) as ctx:
                bus.run_until_idle()

        self.assertNotIsInstance(ctx.exception, PublishFailed)
        self.assertIsInstance(ctx.exception.__cause__, nats.errors.MaxPayloadError)
        self.assertEqual(calls, 1)

    def test_wrong_stream_config_fails_fast_with_bus_error(self):
        ns = "cfgfail" + uuid.uuid4().hex[:8]
        first = JetStreamLog(ns, max_messages=10, drop_on_close=True)
        self.addCleanup(first.close)

        with self.assertRaises(BusError) as ctx:
            JetStreamLog(ns, max_messages=20, create=True)

        self.assertNotIsInstance(ctx.exception, PublishFailed)
        self.assertIsInstance(ctx.exception.__cause__, nats.js.errors.BadRequestError)


@nats_support.needs_server
class JetStreamTransientRetryTests(ZiplinePlutoFixture):
    """(a) Real NATS server transient failures: proxy drop mid-run, server restart, and Nats-Msg-Id dedup."""

    def test_nats_msg_id_header_is_sent_for_every_append_and_deduplicates_on_server(self):
        log = JetStreamLog(drop_on_close=True)
        bus = LogBus(log)
        self.addCleanup(bus.close)

        seen = []
        bus.subscribe("t", lambda d: seen.append((d.envelope.msg_id, d.envelope.payload)), start=Start.EARLIEST)
        # Two publishes with the same bus msg_id must both deliver (S7), yet each append gets its own Nats-Msg-Id.
        bus.publish("t", b"hello", type="t", logical_ts=0, producer_id="p", msg_id="det-id-1")
        bus.publish("t", b"hello-again", type="t", logical_ts=1, producer_id="p", msg_id="det-id-1")
        bus.run_until_idle()
        self.assertEqual(seen, [("det-id-1", b"hello"), ("det-id-1", b"hello-again")])

        # Direct Log.append (no bus msg_id at all) also carries Nats-Msg-Id: <log id>:<number>.
        raw_log = JetStreamLog(drop_on_close=True, max_age=60.0)
        self.addCleanup(raw_log.close)
        raw_log.append("t", b"direct")
        raw_log.read_new()

        async def check_dedup(target, seq):
            raw = await target._js.get_msg(target.namespace, seq)
            sent_id = raw.headers.get("Nats-Msg-Id")
            ack = await target._js.publish(
                target.namespace + ".t", raw.data, headers={"Nats-Msg-Id": sent_id}
            )
            info = await target._js.stream_info(target.namespace)
            return sent_id, ack.duplicate, info.state.messages, info.config.duplicate_window

        id1, dup1, msgs1, win1 = log._io.call(check_dedup(log, 1), 10)
        id2, dup2, msgs2, _ = log._io.call(check_dedup(log, 2), 10)
        self.assertEqual(id1, f"{log._id}:1")
        self.assertEqual(id2, f"{log._id}:2")
        self.assertTrue(dup1)
        self.assertTrue(dup2)
        self.assertEqual(msgs1, 2)
        self.assertEqual(msgs2, 2)
        self.assertGreaterEqual(win1, 120.0)

        raw_id, raw_dup, raw_msgs, raw_win = raw_log._io.call(check_dedup(raw_log, 1), 10)
        self.assertEqual(raw_id, f"{raw_log._id}:1")
        self.assertTrue(raw_dup)
        self.assertEqual(raw_msgs, 1)
        self.assertEqual(raw_win, 60.0)

    def test_attach_create_false_uses_existing_stream_duplicate_window(self):
        """H3: create=False reads duplicate_window and max_age from stream_info and derives _window/_span."""
        creator = JetStreamLog(drop_on_close=True, max_age=10.0)
        self.addCleanup(creator.close)
        self.assertEqual(creator._window, 10.0)
        self.assertEqual(creator._span, 5.0)

        attached = JetStreamLog(creator.namespace, create=False)
        self.addCleanup(attached.close)
        self.assertEqual(attached._window, 10.0)
        self.assertEqual(attached._span, 5.0)

    def test_read_new_wait_longer_than_slice_returns_message_published_later(self):
        """N1: read_new(wait=2.5) on an idle real stream keeps waiting past _SLICE (1.0 s) and returns a message at 1.5 s."""
        reader = JetStreamLog(drop_on_close=True)
        self.addCleanup(reader.close)
        writer = JetStreamLog(reader.namespace, create=False)
        self.addCleanup(writer.close)

        def publish_later():
            time.sleep(1.5)
            writer.append("t", b"after-slice")
            writer.read_new()

        publisher = threading.Thread(target=publish_later, daemon=True)
        publisher.start()
        try:
            started = time.monotonic()
            entries = reader.read_new(wait=2.5, complete=True)
            elapsed = time.monotonic() - started
        finally:
            publisher.join(10)

        self.assertEqual([(topic, data) for _, topic, data, _ in entries], [("t", b"after-slice")])
        self.assertGreaterEqual(elapsed, 1.3)
        self.assertLess(elapsed, 4.0)

    def test_proxy_drop_mid_run_produces_identical_frame(self):
        # Baseline in-memory run
        alias_plain = "cancel_orders_{}".format(next(RUNS))
        plain = _run(
            self._pluto_tempdir, alias_plain, self._environ, modules={alias_plain: SCENARIO_MODULES["cancel_orders"]}
        ).frame()

        # Networked run through a TCP proxy that drops the connection mid-run
        parsed = urllib.parse.urlparse(DEFAULT_URL)
        proxy = _DroppingTcpProxy(parsed.hostname or "127.0.0.1", parsed.port or 4222, drop_after_client_bytes=8000)
        proxy.start()
        self.addCleanup(proxy.stop)

        proxy_url = f"nats://127.0.0.1:{proxy.port}"
        built = []

        def make():
            bus = SerializingBus(LogBus(JetStreamLog(url=proxy_url, drop_on_close=True)), phases.codec())
            built.append(bus)
            self.addCleanup(bus.close)
            return bus

        alias_net = "cancel_orders_{}".format(next(RUNS))
        with mock.patch.object(process_manager, "InMemoryBus", make):
            networked = _run(
                self._pluto_tempdir, alias_net, self._environ, modules={alias_net: SCENARIO_MODULES["cancel_orders"]}
            ).frame()

        self.assertEqual(len(built), 1)
        self.assertEqual(proxy.drops, 1)
        self.assertEqual(built[0].dead_letters(), ())
        built[0].close()

        self.assertTrue((plain.index == networked.index).all())
        self.assertEqual(sorted(plain.columns), sorted(networked.columns))
        self.assertEqual(test_utils.frame_errors(plain, networked), [])

    @unittest.skipUnless(NATS_SERVER_BIN and os.path.exists(NATS_SERVER_BIN), "nats-server binary not found")
    def test_server_restart_mid_run_recovers_all_messages(self):
        store_dir = tempfile.mkdtemp(prefix="nats_restart_")
        self.addCleanup(shutil.rmtree, store_dir, ignore_errors=True)
        port = _free_port()
        url = f"nats://127.0.0.1:{port}"
        proc_ref: list[subprocess.Popen | None] = [None]

        def stop_proc():
            proc = proc_ref[0]
            if proc is not None and proc.poll() is None:
                proc.terminate()
                proc.wait(timeout=5)

        self.addCleanup(stop_proc)

        def start_nats():
            proc = subprocess.Popen(
                [NATS_SERVER_BIN, "-js", "-p", str(port), "-sd", store_dir],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                if server_available(url, timeout=0.2):
                    proc_ref[0] = proc
                    return proc
                time.sleep(0.05)
            proc.terminate()
            proc.wait(timeout=5)
            raise RuntimeError("nats-server did not start in time")

        proc = start_nats()
        log = JetStreamLog(drop_on_close=False, url=url)
        bus = LogBus(log)

        def close_bus():
            try:
                bus.close()
            except BusError:
                pass

        self.addCleanup(close_bus)
        seen = []
        bus.subscribe("t", lambda d: seen.append(d.envelope.payload), start=Start.EARLIEST)

        for i in range(5):
            bus.publish("t", b"%d" % i, type="t", logical_ts=i, producer_id="p", msg_id=f"m-{i}")
        bus.run_until_idle()
        self.assertEqual(seen, [b"0", b"1", b"2", b"3", b"4"])

        # Publish messages in flight right as the server terminates, then publish more while the server is down.
        for i in range(5, 10):
            bus.publish("t", b"%d" % i, type="t", logical_ts=i, producer_id="p", msg_id=f"m-{i}")
        proc.terminate()
        proc.wait(timeout=5)
        for i in range(10, 15):
            bus.publish("t", b"%d" % i, type="t", logical_ts=i, producer_id="p", msg_id=f"m-{i}")
        proc = start_nats()

        for i in range(15, 20):
            bus.publish("t", b"%d" % i, type="t", logical_ts=i, producer_id="p", msg_id=f"m-{i}")
        bus.run_until_idle()
        self.assertEqual(seen, [b"%d" % i for i in range(20)])
        bus.close()

    @unittest.skipUnless(NATS_SERVER_BIN and os.path.exists(NATS_SERVER_BIN), "nats-server binary not found")
    def test_reconnect_exhaustion_is_bounded_by_timeout(self):
        store_dir = tempfile.mkdtemp(prefix="nats_exhaust_")
        self.addCleanup(shutil.rmtree, store_dir, ignore_errors=True)
        port = _free_port()
        url = f"nats://127.0.0.1:{port}"

        proc = subprocess.Popen(
            [NATS_SERVER_BIN, "-js", "-p", str(port), "-sd", store_dir],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )

        def stop_proc():
            if proc.poll() is None:
                proc.terminate()
                proc.wait(timeout=5)

        self.addCleanup(stop_proc)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if server_available(url, timeout=0.2):
                break
            time.sleep(0.05)
        else:
            proc.terminate()
            proc.wait(timeout=5)
            self.fail("nats-server did not start in time")

        log = JetStreamLog(drop_on_close=False, url=url, timeout=0.6)
        bus = LogBus(log)

        def close_bus():
            try:
                bus.close()
            except BusError:
                pass

        self.addCleanup(close_bus)
        bus.publish("t", b"before", type="t", logical_ts=0, producer_id="p")
        bus.run_until_idle()

        proc.terminate()
        proc.wait(timeout=5)

        started = time.monotonic()
        bus.publish("t", b"during-outage", type="t", logical_ts=1, producer_id="p")
        with self.assertRaises(BusError) as ctx:
            bus.run_until_idle()
        elapsed = time.monotonic() - started
        self.assertLess(elapsed, 4.0)
        self.assertIn("0.6 s", str(ctx.exception))


if __name__ == "__main__":
    unittest.main()
