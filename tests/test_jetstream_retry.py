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

from pluto import examples  # noqa: E402
from pluto.bus import BusError, InMemoryBus, PublishFailed, SerializingBus, Start  # noqa: E402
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

SCRATCH_ROOT = "/home/yves/.cache/hades-pluto-dev/stage2-jsretry"
NATS_SERVER_BIN = "/home/yves/.cache/hades-spike/brokers/nats/nats-server"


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
        with self._lock:
            for sock in self._active_sockets:
                try:
                    sock.close()
                except OSError:
                    pass
            self._active_sockets.clear()
        self._thread.join(5)

    def _serve(self) -> None:
        assert self._server is not None
        while not self._stop.is_set():
            try:
                client, _ = self._server.accept()
            except TimeoutError:
                continue
            except OSError:
                break
            threading.Thread(target=self._handle, args=(client,), daemon=True).start()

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
                    if count_bytes and self._drop_after_client_bytes is not None and self.drops == 0:
                        self._client_bytes += len(data)
                        if self._client_bytes >= self._drop_after_client_bytes:
                            self.drops += 1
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


class _StubBroker:
    """In-memory stand-in for a JetStream stream + pull consumer + nats Client for deterministic unit tests."""

    def __init__(self) -> None:
        self.stream: list[SimpleNamespace] = []
        self.seen_ids: dict[str, int] = {}
        self.cursor = 0
        self.nc = SimpleNamespace(_pending=[], _pending_data_size=0, is_reconnecting=False, last_error=None)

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

    async def consumer_info(self):
        return SimpleNamespace(num_pending=len(self.stream) - self.cursor)

    async def stream_info(self, namespace: str):
        return SimpleNamespace(state=SimpleNamespace(first_seq=1 if self.stream else 0))


def _make_stub_log(broker: _StubBroker, publish_async, *, timeout: float = 2.0) -> JetStreamLog:
    log = JetStreamLog.__new__(JetStreamLog)
    log.namespace = "stubns"
    log._prefix = "stubns."
    log._id = "log123456789"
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
    log._resent = set()
    log._wake = asyncio.Event()
    log._connected = asyncio.Event()
    log._connected.set()
    log._sending = False
    log._stopped = False
    log._epoch = 0
    log._retry_after = 0.0
    log._failures = 0
    log._unavailable_since = None
    log._ack_seq = {}
    log._read_seq = 0
    log._nc = broker.nc
    log._js = SimpleNamespace(publish_async=publish_async, stream_info=broker.stream_info)
    log._sub = SimpleNamespace(fetch=broker.fetch, consumer_info=broker.consumer_info)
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
                await log._on_disconnect()
                self.assertEqual(broker.nc._pending, [])
                self.assertEqual(broker.nc._pending_data_size, 0)
                self.assertEqual([item.number for item in log._retry_queue], [1, 2, 3])

                await log._on_reconnect()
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
            ):
                with self.subTest(err=type(err).__name__):
                    broker = _StubBroker()
                    log = _make_stub_log(broker, mock.AsyncMock())
                    await log._on_error(err)
                    self.assertIsInstance(log._failure, BusError)
                    self.assertIs(log._failure.__cause__, err)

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

    def test_proxy_drop_mid_run_produces_identical_frame(self):
        # Baseline in-memory run
        alias_plain = "cancel_orders_{}".format(next(RUNS))
        plain = _run(
            self._pluto_tempdir, alias_plain, self._environ, modules={alias_plain: SCENARIO_MODULES["cancel_orders"]}
        ).frame()

        # Networked run through a TCP proxy that drops the connection mid-run
        proxy = _DroppingTcpProxy("127.0.0.1", 4222, drop_after_client_bytes=8000)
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

    @unittest.skipUnless(os.path.exists(NATS_SERVER_BIN), "nats-server binary not found")
    def test_server_restart_mid_run_recovers_all_messages(self):
        store_dir = tempfile.mkdtemp(prefix="nats_restart_", dir=SCRATCH_ROOT)
        self.addCleanup(lambda: shutil.rmtree(store_dir, ignore_errors=True))
        port = _free_port()
        url = f"nats://127.0.0.1:{port}"

        def start_nats():
            proc = subprocess.Popen(
                [NATS_SERVER_BIN, "-js", "-p", str(port), "-sd", store_dir],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                if server_available(url, timeout=0.2):
                    return proc
                time.sleep(0.05)
            proc.terminate()
            raise RuntimeError("nats-server did not start in time")

        proc = start_nats()
        try:
            log = JetStreamLog(drop_on_close=False, url=url)
            bus = LogBus(log)
            seen = []
            bus.subscribe("t", lambda d: seen.append(d.envelope.payload), start=Start.EARLIEST)

            for i in range(5):
                bus.publish("t", b"%d" % i, type="t", logical_ts=i, producer_id="p", msg_id=f"m-{i}")
            bus.run_until_idle()
            self.assertEqual(seen, [b"0", b"1", b"2", b"3", b"4"])

            # Restart the real nats-server mid-run
            proc.terminate()
            proc.wait(timeout=5)
            proc = start_nats()

            for i in range(5, 10):
                bus.publish("t", b"%d" % i, type="t", logical_ts=i, producer_id="p", msg_id=f"m-{i}")
            bus.run_until_idle()
            self.assertEqual(seen, [b"%d" % i for i in range(10)])
            bus.close()
        finally:
            if proc.poll() is None:
                proc.terminate()
                proc.wait(timeout=5)

    @unittest.skipUnless(os.path.exists(NATS_SERVER_BIN), "nats-server binary not found")
    def test_reconnect_exhaustion_is_bounded_by_timeout(self):
        store_dir = tempfile.mkdtemp(prefix="nats_exhaust_", dir=SCRATCH_ROOT)
        self.addCleanup(lambda: shutil.rmtree(store_dir, ignore_errors=True))
        port = _free_port()
        url = f"nats://127.0.0.1:{port}"

        proc = subprocess.Popen(
            [NATS_SERVER_BIN, "-js", "-p", str(port), "-sd", store_dir],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if server_available(url, timeout=0.2):
                break
            time.sleep(0.05)
        else:
            proc.terminate()
            self.fail("nats-server did not start in time")

        try:
            log = JetStreamLog(drop_on_close=False, url=url, timeout=0.6)
            bus = LogBus(log)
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
            try:
                bus.close()
            except BusError:
                pass
        finally:
            if proc.poll() is None:
                proc.terminate()
                proc.wait(timeout=5)


if __name__ == "__main__":
    unittest.main()
