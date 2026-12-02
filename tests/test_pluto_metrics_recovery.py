"""A metrics consumer that lost its memory (a crash) is rebuilt from the book's stream.

The consumer is a fold of ``book.stream`` (its own durable input): a new ``StreamMetrics`` with a new tracker, subscribed
with ``start=Start.EARLIEST``, folds the stream from the start of the run, reads the same observation points and gives
the frame of a run without the crash, every column exact (rtol=0, atol=0). Market data is not replayed: the consumer reads
none. The stream must still be whole: a retention window that dropped its start is ``PositionTooOld``.
"""
import itertools
import types
import unittest

import pandas as pd
from parameterized import parameterized

from zipline.finance import asset_restrictions

from pluto import examples
from pluto.bus import InMemoryBus, PositionTooOld, Retention, SerializingBus, Start
from pluto.control import phases
from pluto.control.controllable import running_behavior
from pluto.control.controller import controller, process_manager, simulation_behavior
from pluto.control.loop import simulation_loop
from pluto.control.processes import in_memory, processes
from pluto.data import caching
from pluto.data.universes import core as uni_core
from pluto.finance.blotter import simulation_blotter
from pluto.finance.markets import market_simulation
from pluto.finance.metrics import consumer as metrics_consumer
from pluto.setup import directory_setup
from pluto.sources import benchmark_source as source
from pluto.test_utils import test_utils
from pluto.trading_calendars import calendar_utils as cu

from protos import book_pb2

from tests import nats_support
from tests.pluto_scenarios import SCENARIO_MODULES
from tests.test_pluto_direct_calls import _make_data_portal, _setup_run_inputs
from tests.test_pluto_zipline_oracle import ZiplinePlutoFixture

RUNS = itertools.count()

RUN_SPECS = {
    'buy_and_hold': (examples.EXAMPLE_MODULES, 'buy_and_hold', dict(end=pd.Timestamp('2008-01-25', tz='utc'))),
    'cancel_orders': (SCENARIO_MODULES, 'cancel_orders', {}),
    'dividends': (SCENARIO_MODULES, 'dividends', {}),
}

CALENDAR = 'XNYS'


class _Run(object):
    """One run with its four components built each from its own inputs and the bus; the metrics consumer can be
    dropped between two ticks and rebuilt."""

    def __init__(self, tempdir, environ_, run_name, bus):
        modules, name, overrides = RUN_SPECS[run_name]
        args, path_ = modules[name]
        alias = 'metrics_recovery_{}_{}'.format(name, next(RUNS))
        stp, eng_stp, path_ = _setup_run_inputs(tempdir, alias, environ_, {name: ({**args, **overrides}, path_)}, name)
        calendar = cu.get_calendar_in_range(CALENDAR, stp.start, stp.end)
        uni = uni_core.get_universe(stp.trading_universe, tempdir, caching.InMemoryCache(), stp.environ)
        self.bus = bus
        self._stp = stp
        self._calendar = calendar
        self._benchmark = source.SimulationBenchmarkSource(calendar, calendar.sessions, uni.benchmark, 150)
        self._alias = alias

        directory_setup.add_strategy_script(tempdir, alias, path_)
        self.runtime = in_memory.InMemoryControllableStub(tempdir, 'backtesting', bus, running_behavior.Blocking())
        initializer = processes.ProcessInitializer(self.runtime)
        stp.fractional = initializer.initialize(stp, alias).fractional
        process = initializer.start(stp)

        broker_dp = _make_data_portal(uni, calendar)
        market = market_simulation.MarketSimulation(eng_stp, stp.data_frequency)
        market.add_bar_data(broker_dp, asset_restrictions.NoRestrictions())
        self.manager = process_manager.StrategyManager(uni.asset_finder, stp, bus=bus)
        self.manager.add_data_portal(CALENDAR, broker_dp)
        self.manager.add_ledger(CALENDAR)
        self.manager.add_blotter(CALENDAR, simulation_blotter.SimulationBlotter(eng_stp))
        self.manager.attach_market(market)
        self.manager.add_strategy(types.SimpleNamespace(process_id=process.process_id))

        self.dropped = []  # consumers dropped by a crash, with the sequence they had reached
        self.metrics, self.tracker = self.build_metrics(Start.LATEST)

        behavior = simulation_behavior.SimulationControllerBehavior(stp.data_frequency)
        behavior.add_data_portal(CALENDAR, _make_data_portal(uni, calendar))
        self.ctl = controller.Controller(bus, behavior)
        self.loop = simulation_loop.SimulationLoop(stp.start, stp.end, stp.data_frequency)
        self.loop.add_clock(CALENDAR)

    def build_metrics(self, start):
        tracker = test_utils.TestMetricsTracker(
            self._alias, self._benchmark, self._calendar.sessions, self._stp.capital, self._calendar)
        start_dt = simulation_loop.SimulationLoop(self._stp.start, self._stp.end, self._stp.data_frequency).start_dt
        metrics = metrics_consumer.StreamMetrics(start_dt, self._stp.capital, tracker)
        metrics.subscribe(self.bus, start=start)
        return metrics, tracker

    def crash_metrics(self):
        """The consumer loses everything: a new one, with a new tracker, reads the stream from the start. The dropped one
        is kept to check that it folds nothing more."""
        self.metrics.close()
        self.dropped.append((self.metrics, self.metrics.replica.sequence))
        self.metrics, self.tracker = self.build_metrics(Start.EARLIEST)

    def frame(self, crash_after=()):
        """Runs to the end, crashing the consumer after the ticks in ``crash_after``; returns the tracker's frame and
        the number of ticks."""
        ticks = 0
        for _ in self.loop.start(self.ctl):
            if ticks in crash_after:
                self.crash_metrics()
            ticks += 1
        test_utils._drain_metrics(self.bus, self.metrics, self.manager.broker.sequence, self.ctl.phase_timeout)
        self.metrics.raise_if_failed()
        for metrics, sequence in self.dropped:
            assert metrics.replica.sequence == sequence, 'a closed metrics consumer went on folding the stream'
        return self.tracker.frame(), ticks

    def close(self):
        for component in (self.ctl, self.manager, self.runtime, self.metrics):
            component.close()


class _RunFrames(object):
    """What both test classes share: a run's frame, with crashes of the consumer."""

    def run_frame(self, run_name, make_bus, crash_after=()):
        bus = make_bus()
        self.addCleanup(bus.close)  # a failed run leaves no stream on a shared server (close is idempotent)
        run = _Run(self._pluto_tempdir, self._environ, run_name, bus)
        try:
            frame, ticks = run.frame(crash_after)
            self.assertEqual(run.metrics.replica.sequence, run.manager.broker.sequence)
        finally:
            run.close()
        self.assertEqual(bus.dead_letters(), ())
        return frame, ticks

    def assert_same_frame(self, expected, actual):
        self.assertTrue((expected.index == actual.index).all())
        self.assertEqual(sorted(expected.columns), sorted(actual.columns))
        self.assertEqual(test_utils.frame_errors(expected, actual), [])


class MetricsRecoveryTests(_RunFrames, ZiplinePlutoFixture):
    @parameterized.expand([
        ('buy_and_hold', False),
        ('buy_and_hold', True),
        ('cancel_orders', True),
        ('dividends', True),
    ])
    def test_a_rebuilt_consumer_gives_the_frame_of_a_run_without_the_crash(self, run_name, serialising):
        def make_bus():
            return SerializingBus(InMemoryBus(), phases.codec()) if serialising else InMemoryBus()

        expected, ticks = self.run_frame(run_name, make_bus)
        self.assertGreater(ticks, 3)
        for crash_after in ((ticks // 2,), (0, ticks // 3, ticks - 2), (ticks - 1,)):
            with self.subTest(crash_after=crash_after):
                actual, _ = self.run_frame(run_name, make_bus, crash_after)
                self.assert_same_frame(expected, actual)

    def test_a_trimmed_stream_cannot_rebuild_a_consumer(self):
        bus = InMemoryBus(retention=Retention(max_messages=2))
        for sequence in range(1, 6):
            bus.publish(phases.BOOK_STREAM_TOPIC, book_pb2.BookEvent(sequence=sequence), type='BookEvent',
                        logical_ts=sequence, producer_id=phases.BROKER_ID, key='s1')
        metrics = metrics_consumer.StreamMetrics(pd.Timestamp('2008-01-02', tz='utc'), 1e6, tracker=None)
        with self.assertRaises(PositionTooOld):
            metrics.subscribe(bus, start=Start.EARLIEST)

    def test_closed_components_handle_nothing(self):
        """After `close()` (twice: it is idempotent) no component of the run handles anything: a message on every topic
        the run used is delivered to nobody."""
        bus = InMemoryBus()
        self.addCleanup(bus.close)
        run = _Run(self._pluto_tempdir, self._environ, 'buy_and_hold', bus)
        run.frame()
        # every topic of the run, and metrics.failed, which a run without a failure never published
        topics = sorted({entry.topic for entry in bus.read_log()} | {phases.METRICS_FAILED_TOPIC})
        self.assertIn(phases.BOOK_STREAM_TOPIC, topics)
        run.close()
        run.close()
        for n, topic in enumerate(topics):
            bus.publish(topic, object(), type='probe', logical_ts=10 ** 18, producer_id='probe', msg_id='probe/{}'.format(n))
        self.assertEqual(bus.run_until_idle(), 0)
        self.assertEqual(bus.dead_letters(), ())


@nats_support.needs_server
class MetricsRecoveryOverJetStreamTests(_RunFrames, ZiplinePlutoFixture):
    """The same rebuild with the bus of the run on a NATS JetStream stream: the new consumer reads the stream from the
    server."""

    def test_a_rebuilt_consumer_gives_the_frame_of_a_run_without_the_crash(self):
        from pluto.bus.jetstream import JetStreamLog
        from pluto.bus.log import LogBus

        def make_bus():
            return SerializingBus(LogBus(JetStreamLog(drop_on_close=True)), phases.codec())

        expected, ticks = self.run_frame('buy_and_hold', InMemoryBus)
        actual, _ = self.run_frame('buy_and_hold', make_bus, (ticks // 2,))
        self.assert_same_frame(expected, actual)


if __name__ == '__main__':
    unittest.main()
