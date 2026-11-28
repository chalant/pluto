"""Tests for JetStream failure classification, Nats-Msg-Id deduplication, and transient retries.

Covers:
  (a) Transient publish/read failures against a real NATS server (TCP proxy drop mid-run, server restart mid-run,
      and Nats-Msg-Id deduplication on ambiguous publishes).
  (b) Permanent failures (MaxPayloadError, wrong stream config / BadRequestError) failing fast with BusError, not
      10 retries and not PublishFailed.
  (c) Unit-level classification of all reachable nats-py / asyncio exceptions.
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
from unittest import mock

from tests import nats_support

nats_support.require_module()

import nats  # noqa: E402
import nats.errors  # noqa: E402
import nats.js.errors  # noqa: E402

from pluto import examples  # noqa: E402
from pluto.bus import BusError, InMemoryBus, PublishFailed, SerializingBus, Start  # noqa: E402
from pluto.bus.jetstream import (  # noqa: E402
    DEFAULT_URL,
    JetStreamLog,
    is_transient_publish_error,
    is_transient_read_error,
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

    def test_transient_publish_errors(self):
        transient = [
            TimeoutError(),
            asyncio.TimeoutError(),
            OSError("reset"),
            ConnectionResetError("reset"),
            nats.errors.TimeoutError(),
            nats.errors.FlushTimeoutError(),
            nats.errors.ConnectionClosedError(),
            nats.errors.ConnectionDrainingError(),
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
                self.assertTrue(is_transient_publish_error(err))

    def test_permanent_publish_errors(self):
        permanent = [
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
                self.assertFalse(is_transient_publish_error(err))

    def test_read_error_classification(self):
        for err in (
            TimeoutError(),
            nats.errors.TimeoutError(),
            nats.js.errors.FetchTimeoutError(),
            nats.js.errors.FetchDisconnectedError(),
            nats.errors.ConnectionClosedError(),
            nats.errors.ConnectionDrainingError(),
            nats.errors.OutboundBufferLimitError(),
            nats.js.errors.ServiceUnavailableError(code=503, description="unavailable"),
            nats.js.errors.ServerError(code=500, description="server error"),
            nats.js.errors.PinIdMismatchError(code=423, description="pin mismatch"),
        ):
            with self.subTest(transient_read=type(err).__name__):
                self.assertTrue(is_transient_read_error(err))

        for err in (
            nats.js.errors.NotFoundError(code=404, description="not found"),
            nats.js.errors.BadRequestError(code=400, description="bad request"),
            nats.js.errors.APIError(code=403, description="forbidden"),
            nats.errors.SlowConsumerError("s", "r", 1, None),
            nats.errors.BadSubscriptionError(),
            ValueError("bad"),
        ):
            with self.subTest(permanent_read=type(err).__name__):
                self.assertFalse(is_transient_read_error(err))

    def test_fail_wraps_transient_as_publish_failed_and_permanent_as_bus_error(self):
        log = JetStreamLog.__new__(JetStreamLog)
        log._failure = None
        cause_t = nats.js.errors.ServiceUnavailableError(code=503, description="unavailable")
        log._fail(cause_t)
        self.assertIsInstance(log._failure, PublishFailed)
        self.assertIs(log._failure.__cause__, cause_t)

        log2 = JetStreamLog.__new__(JetStreamLog)
        log2._failure = None
        cause_p = nats.errors.MaxPayloadError()
        log2._fail(cause_p)
        self.assertIsInstance(log2._failure, BusError)
        self.assertNotIsInstance(log2._failure, PublishFailed)
        self.assertIs(log2._failure.__cause__, cause_p)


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

    def test_nats_msg_id_header_is_sent_and_deduplicates_on_server(self):
        log = JetStreamLog(drop_on_close=True)
        bus = LogBus(log)
        self.addCleanup(bus.close)

        bus.publish("t", b"hello", type="t", logical_ts=0, producer_id="p", msg_id="det-id-1")
        bus.run_until_idle()

        # Publishing again directly with the same Nats-Msg-Id is deduplicated by JetStream.
        async def check_dedup():
            raw = await log._js.get_msg(log.namespace, 1)
            sent_id = raw.headers.get("Nats-Msg-Id")
            ack = await log._js.publish(
                log.namespace + ".t", b"hello", headers={"Nats-Msg-Id": sent_id}
            )
            info = await log._js.stream_info(log.namespace)
            return sent_id, ack.duplicate, info.state.messages

        sent_id, duplicate, msgs = log._io.call(check_dedup(), 10)
        self.assertIn("det-id-1", sent_id)
        self.assertTrue(duplicate)
        self.assertEqual(msgs, 1)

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


if __name__ == "__main__":
    unittest.main()
