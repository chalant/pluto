"""Tests for stage 2 direct-call removal: wire fidelity for ``book.stream`` and component isolation.

Each component of a run (controller, broker side, strategy runtime, metrics consumer) is built from only its own local
inputs and a per-component ``Bus`` facade over a ``SerializingBus``:

* only protobuf bytes cross between components (verified on the inner bus);
* no component receives another component's Python object at construction or runtime (not even ``StrategyStub`` to
  ``StrategyManager``, nor ``StrategyManager`` to ``InMemoryControllableStub``);
* after a full run, walking ``gc.get_referents`` from each component (stopping at its bus facade, types and modules,
  while still traversing closures and bound methods) proves no component retains a direct reference to any other
  component (verified with a negative control).
"""
import gc
import itertools
import types
import unittest

import numpy as np
import pandas as pd

from zipline.assets import Equity, ExchangeInfo, Future
from zipline.data import data_portal
from zipline.data.adjustments import Dividend, StockDividend
from zipline.finance import asset_restrictions
from zipline.finance.execution import LimitOrder, MarketOrder, StopLimitOrder, StopOrder
from zipline.finance.order import ORDER_STATUS, Order
from zipline.finance.transaction import Transaction

from pluto import examples
from pluto.broker_service import events, wire
from pluto.bus import Bus, InMemoryBus, SerializingBus
from pluto.control import phases
from pluto.control.controllable import running_behavior
from pluto.control.controller import controller, process_manager, simulation_behavior
from pluto.control.loop import simulation_loop
from pluto.control.processes import in_memory
from pluto.data import caching
from pluto.data.universes import core as uni_core
from pluto.finance.blotter import simulation_blotter
from pluto.finance.broker import broker_setup as bks
from pluto.finance.markets import market_simulation
from pluto.finance.metrics import consumer as metrics_consumer, performance
from pluto.setup import engine_setup, run_setup
from pluto.sources import benchmark_source as source
from pluto.test_utils import test_utils
from pluto.trading_calendars import calendar_utils as cu

from parameterized import parameterized

from protos import book_pb2, clock_pb2

from tests.pluto_scenarios import SCENARIO_MODULES
from tests.test_pluto_examples import _run
from tests.test_pluto_phases_run import RecordingBus
from tests.test_pluto_zipline_oracle import ZiplinePlutoFixture

RUNS = itertools.count()

TS = pd.Timestamp('2020-01-02 14:31:00.123456789', tz='UTC')
PAY_DATE = pd.Timestamp('2020-01-15', tz='UTC')


def _equity(sid=1, symbol='AAA'):
    return Equity(
        sid,
        ExchangeInfo('XNYS', 'XNYS', 'US'),
        symbol=symbol,
        asset_name=symbol + ' Corp',
        start_date=pd.Timestamp('2010-01-04'),
        end_date=pd.Timestamp('2025-12-31'),
        first_traded=pd.Timestamp('2010-01-05'),
        auto_close_date=pd.Timestamp('2026-01-01'),
    )


def _future(sid=3, symbol='ESZ20'):
    return Future(
        sid,
        ExchangeInfo('XCME', 'XCME', 'US'),
        symbol=symbol,
        root_symbol='ES',
        asset_name='E-Mini S&P 500',
        start_date=pd.Timestamp('2020-01-02'),
        end_date=pd.Timestamp('2020-12-18'),
        first_traded=pd.Timestamp('2020-01-03'),
        auto_close_date=pd.Timestamp('2020-12-17'),
        notice_date=pd.Timestamp('2020-12-15'),
        expiration_date=pd.Timestamp('2020-12-18'),
        tick_size=0.25,
        multiplier=50.0,
    )


def _order(asset, *, with_optionals=False, amount=None, filled=None, id_suffix=None):
    order = Order(
        session_id='sess-1',
        dt=TS,
        asset=asset,
        amount=(-100 if with_optionals else 50) if amount is None else amount,
        stop=98.5 if with_optionals else None,
        limit=101.25 if with_optionals else None,
        filled=(25 if with_optionals else 0) if filled is None else filled,
        commission=1.25 if with_optionals else 0.0,
        id_='ord-{}'.format(id_suffix or ('opt' if with_optionals else 'plain')),
    )
    order.created = pd.Timestamp('2020-01-02 14:26:00.123456789', tz='UTC')
    if with_optionals:
        order.reason = 'rejected by test'
        order._status = ORDER_STATUS.REJECTED
        order.stop_reached = True
        order.limit_reached = True
        order.broker_order_id = 42
    return order

class _ComponentSubscription(object):
    __slots__ = ('_facade', 'id')

    def __init__(self, facade, sub_id):
        self._facade = facade
        self.id = sub_id

    def cancel(self) -> None:
        self._facade._cancel(self.id)


class _ComponentBus(object):
    """Per-component facade over a ``Bus`` exposing only the public ``Bus`` interface.

    Each component gets its own ``_ComponentBus`` instance so no component shares a bus object directly with another
    or can inspect another component's subscriptions; the reachability check stops at these facades. Does not subclass
    ``Bus`` directly so ``isinstance(..., Bus)`` verifies structural conformance to the protocol.
    """

    def __init__(self, inner: Bus):
        self._inner = inner
        self._subscriptions = {}

    @property
    def networked(self) -> bool:
        return self._inner.networked

    def publish(self, topic, payload, **kwargs):
        return self._inner.publish(topic, payload, **kwargs)

    def subscribe(self, topic_or_pattern, handler, *, group=None, start=None, rank=0):
        sub = self._inner.subscribe(topic_or_pattern, handler, group=group, start=start, rank=rank)
        self._subscriptions[sub.id] = sub
        return _ComponentSubscription(self, sub.id)

    def _cancel(self, sub_id) -> None:
        sub = self._subscriptions.pop(sub_id, None)
        if sub is not None:
            sub.cancel()

    def ack(self, delivery) -> None:
        self._inner.ack(delivery)

    def nack(self, delivery) -> None:
        self._inner.nack(delivery)

    def step(self) -> bool:
        return self._inner.step()

    def run_until_idle(self, max_deliveries: int | None = None) -> int:
        return self._inner.run_until_idle(max_deliveries)

    def poll(self, timeout: float = 0.0) -> bool:
        return self._inner.poll(timeout)

    def position_of(self, delivery):
        return self._inner.position_of(delivery)

    def oldest(self, topic: str):
        return self._inner.oldest(topic)

    def trim(self, position):
        return self._inner.trim(position)

    def read_log(self, patterns=None, *, producer_ids=None):
        return self._inner.read_log(patterns, producer_ids=producer_ids)

    def dead_letters(self):
        return self._inner.dead_letters()

    def close(self) -> None:
        self._inner.close()

def _reachable(roots, stop_at):
    """Object ids transitively reachable from ``roots``, stopping at ``stop_at`` objects, types and modules.

    Traverses bound method ``__self__`` and function ``__closure__`` cells (so callbacks or closures that capture
    another component are caught), without crossing ``function.__globals__`` (module namespaces).
    """
    stop_ids = {id(obj) for obj in stop_at}
    seen = set()
    stack = [root for root in roots if root is not None and id(root) not in stop_ids]

    while stack:
        obj = stack.pop()
        oid = id(obj)
        if oid in seen or oid in stop_ids:
            continue
        # skip runtime metadata and stack frames (caught exception tracebacks hold frames of the in-process test driver)
        if isinstance(obj, (type, types.ModuleType, types.CodeType, types.TracebackType, types.FrameType)):
            continue
        seen.add(oid)

        if isinstance(obj, types.BuiltinFunctionType):
            # follow bound C/builtin methods (e.g. other_list.append) without crossing into module namespaces
            self_ = getattr(obj, '__self__', None)
            if self_ is not None and not isinstance(self_, types.ModuleType):
                stack.append(self_)
            continue
        if isinstance(obj, types.MethodType):
            stack.append(obj.__self__)
            stack.append(obj.__func__)
            continue
        if isinstance(obj, types.FunctionType):
            if obj.__closure__:
                stack.extend(obj.__closure__)
            if obj.__defaults__:
                stack.extend(obj.__defaults__)
            if obj.__kwdefaults__:
                stack.extend(obj.__kwdefaults__.values())
            if obj.__dict__:
                stack.append(obj.__dict__)
            continue
        for ref in gc.get_referents(obj):
            if id(ref) not in seen and id(ref) not in stop_ids:
                stack.append(ref)

    return seen


def _assert_isolated(testcase, components, stop_at):
    """Asserts that no component's reachable object graph contains any watched object of another component.

    ``components`` maps component name -> ``(roots, watched)`` where ``roots`` are traversed and ``watched`` are the
    objects owned by that component that no other component may hold a reference to.
    """
    leaks = []
    for owner, (roots, _) in components.items():
        reached = _reachable(roots, stop_at)
        for other, (_, watched) in components.items():
            if other == owner:
                continue
            for label, target in watched:
                if id(target) in reached:
                    leaks.append('{} reaches {}.{} ({})'.format(owner, other, label, type(target).__name__))

    if leaks:
        testcase.fail('direct cross-component references found: ' + '; '.join(leaks))


def _make_data_portal(uni, calendar):
    last_session = calendar.last_session
    return data_portal.DataPortal(
        asset_finder=uni.asset_finder,
        trading_calendar=calendar,
        first_trading_day=calendar.first_session,
        equity_minute_reader=uni.equity_minute_bar_reader,
        equity_daily_reader=uni.equity_daily_bar_reader,
        adjustment_reader=uni.adjustment_reader,
        last_available_session=last_session,
        last_available_minute=calendar.session_last_minute(last_session),
    )


def _setup_run_inputs(dir_, alias, environ_, modules, name):
    args, path_ = modules[name]

    stp = run_setup.RunSetup('test')
    stp.environ = environ_
    stp.trading_universe = 'test'
    stp.capital = args['capital_base']
    stp.leverage = args['max_leverage']
    stp.max_leverage = args['max_leverage']
    stp.look_back = args['look_back']
    stp.data_frequency = args['data_frequency']
    stp.start = args['start']
    stp.end = args['end']
    stp.clear_perf = True
    stp.remote_cache = False

    fts = bks.FractionalTradeSetup()
    fts.asset_types = {Equity.__name__}
    fts.order_types = {MarketOrder.__name__}
    fts.minimal_fraction = 3
    fts.minimum_purchase = 1.0

    ts = bks.TradeSetup()
    ts.asset_types = {Equity.__name__, Future.__name__}
    ts.order_types = {
        StopOrder.__name__, LimitOrder.__name__, StopLimitOrder.__name__, MarketOrder.__name__}

    stp.fractional_trade_setup = fts
    stp.trade_setup = ts
    stp.commission_models = args['commission_models']
    stp.slippage_models = args['slippage_models']
    stp.tax_models = {}

    eng_stp = engine_setup.EngineSetup()
    eng_stp.slippage_models = {
        Equity: stp.slippage_models['equity'],
        Future: stp.slippage_models['futures'],
    }
    eng_stp.commission_models = {
        Equity: stp.commission_models['equity'],
        Future: stp.commission_models['futures'],
    }
    return stp, eng_stp, path_


class BookStreamWireTests(unittest.TestCase):
    """Every ``events.StreamEvent`` variant survives protobuf + ``SerializingBus`` round-trips losslessly."""

    def _assert_asset_equal(self, actual, expected):
        self.assertIs(type(actual), type(expected))
        self.assertEqual(actual.sid, expected.sid)
        self.assertEqual(actual.symbol, expected.symbol)
        self.assertEqual(actual.asset_name, expected.asset_name)
        self.assertEqual(actual.start_date, expected.start_date)
        self.assertEqual(actual.end_date, expected.end_date)
        self.assertEqual(actual.first_traded, expected.first_traded)
        self.assertEqual(actual.auto_close_date, expected.auto_close_date)
        self.assertEqual(actual.exchange, expected.exchange)
        self.assertEqual(actual.exchange_full, expected.exchange_full)
        self.assertEqual(actual.country_code, expected.country_code)
        self.assertEqual(actual.tick_size, expected.tick_size)
        self.assertEqual(actual.price_multiplier, expected.price_multiplier)
        if isinstance(expected, Future):
            self.assertEqual(actual.root_symbol, expected.root_symbol)
            self.assertEqual(actual.expiration_date, expected.expiration_date)
            self.assertEqual(actual.notice_date, expected.notice_date)

    def _assert_order_equal(self, actual: Order, expected: Order):
        self.assertEqual(actual.id, expected.id)
        self.assertEqual(actual.session_id, expected.session_id)
        self.assertEqual(actual.dt, expected.dt)
        self.assertEqual(actual.dt.value, expected.dt.value)
        self.assertEqual(actual.created, expected.created)
        self.assertEqual(actual.created.value, expected.created.value)
        self.assertEqual(actual.reason, expected.reason)
        self._assert_asset_equal(actual.asset, expected.asset)
        self.assertEqual(actual.amount, expected.amount)
        self.assertIs(type(actual.amount), int if isinstance(expected.amount, (int, np.integer)) else float)
        self.assertEqual(actual.filled, expected.filled)
        self.assertIs(type(actual.filled), int if isinstance(expected.filled, (int, np.integer)) else float)
        self.assertEqual(actual.commission, expected.commission)
        self.assertEqual(actual._status, expected._status)
        self.assertEqual(actual.stop, expected.stop)
        self.assertEqual(actual.limit, expected.limit)
        self.assertEqual(actual.stop_reached, expected.stop_reached)
        self.assertEqual(actual.limit_reached, expected.limit_reached)
        self.assertEqual(actual.direction, expected.direction)
        self.assertEqual(actual.broker_order_id, expected.broker_order_id)

    def _assert_transaction_equal(self, actual: Transaction, expected: Transaction):
        self._assert_asset_equal(actual.asset, expected.asset)
        self.assertEqual(actual.amount, expected.amount)
        self.assertIs(type(actual.amount), int if isinstance(expected.amount, (int, np.integer)) else float)
        self.assertEqual(actual.dt, expected.dt)
        self.assertEqual(actual.dt.value, expected.dt.value)
        self.assertEqual(actual.price, expected.price)
        self.assertEqual(actual.order_id, expected.order_id)

    def test_every_stream_event_variant_round_trips_through_serialising_bus(self):
        a1 = _equity(1, 'AAA')
        a2 = _equity(2, 'BBB')
        fut = _future(3, 'ESZ20')
        plain_order = _order(a1, with_optionals=False)
        opt_order = _order(a2, with_optionals=True)
        frac_order = _order(a1, amount=12.5, filled=3.25, id_suffix='frac')
        fut_order = _order(fut, amount=2, filled=0, id_suffix='fut')

        samples = [
            events.StreamEvent('strat-1', 1, 'XNYS', events.OrderAccepted(plain_order)),
            events.StreamEvent('strat-1', 2, 'XNYS', events.OrderCancelled(opt_order)),
            events.StreamEvent('strat-1', 3, 'XNYS', events.OrderExpired(frac_order)),
            events.StreamEvent('strat-1', 4, 'XNYS', events.OrderRejected(opt_order, 'duplicate order id')),
            events.StreamEvent('strat-1', 5, 'XNYS', events.OrderTriggered(fut_order)),
            events.StreamEvent(
                'strat-1', 6, 'XNYS',
                events.Fill(plain_order, Transaction(a1, 50, TS, 123.45, plain_order.id), 0.75)),
            events.StreamEvent(
                'strat-1', 7, 'XNYS',
                events.Fill(opt_order, Transaction(a2, np.int64(-25), TS, 99.5, opt_order.id), 1.25)),
            events.StreamEvent(
                'strat-1', 8, 'XNYS',
                events.Fill(frac_order, Transaction(a1, 12.5, TS, 100.0, frac_order.id), 0.1)),
            events.StreamEvent(
                'strat-1', 9, 'XCME',
                events.Fill(fut_order, Transaction(fut, 2, TS, 3250.25, fut_order.id), 4.5)),
            events.StreamEvent('strat-1', 10, 'XNYS', events.Commission(a1, 2.5)),
            events.StreamEvent('strat-1', 11, 'XNYS', events.PricesMarked(TS, ((1, 123.45), (2, 99.5)))),
            events.StreamEvent(
                'strat-1', 12, 'XNYS',
                events.Dividends(
                    TS,
                    (Dividend(a1, 0.55, PAY_DATE),),
                    (StockDividend(a1, a2, 0.25, PAY_DATE),))),
            events.StreamEvent('strat-1', 13, 'XNYS', events.SessionStarted(TS)),
            events.StreamEvent('strat-1', 14, 'XNYS', events.Split(((a1, 0.5), (a2, 2.0)))),
            events.StreamEvent(
                'strat-1', 15, 'XCME',
                events.Expiry(Transaction(fut, -2, TS, 3300.0, None))),
            events.StreamEvent(None, 16, 'XNYS', events.Revalued()),
            events.StreamEvent('strat-1', 17, 'XNYS', events.Observed(clock_pb2.SESSION_END, TS)),
        ]
        inner = RecordingBus()
        bus = SerializingBus(inner, phases.codec())
        received = []
        bus.subscribe(phases.BOOK_STREAM_TOPIC, lambda d: received.append(wire.from_message(d.envelope.payload)))

        for se in samples:
            msg = wire.to_message(se)
            bus.publish(
                phases.BOOK_STREAM_TOPIC,
                msg,
                type=phases.message_type(msg),
                logical_ts=TS.value,
                producer_id=phases.BROKER_ID,
                phase=phases.BOOK.rank,
                key='' if se.strategy_id is None else se.strategy_id,
                msg_id=phases.stream_msg_id(se.strategy_id, se.sequence))

        bus.run_until_idle()

        self.assertTrue(all(isinstance(payload, bytes) for _, _, payload in inner.published))
        self.assertEqual(len(received), len(samples))

        for expected, actual in zip(samples, received):
            self.assertEqual(actual.strategy_id, expected.strategy_id)
            self.assertEqual(actual.sequence, expected.sequence)
            self.assertEqual(actual.calendar_name, expected.calendar_name)
            self.assertIs(type(actual.event), type(expected.event))

            match (expected.event, actual.event):
                case (events.OrderAccepted(eo), events.OrderAccepted(ao)) \
                        | (events.OrderCancelled(eo), events.OrderCancelled(ao)) \
                        | (events.OrderExpired(eo), events.OrderExpired(ao)) \
                        | (events.OrderTriggered(eo), events.OrderTriggered(ao)):
                    self._assert_order_equal(ao, eo)
                case (events.OrderRejected(eo, er), events.OrderRejected(ao, ar)):
                    self._assert_order_equal(ao, eo)
                    self.assertEqual(ar, er)
                case (events.Fill(eo, et, ec), events.Fill(ao, at, ac)):
                    self._assert_order_equal(ao, eo)
                    self._assert_transaction_equal(at, et)
                    self.assertEqual(ac, ec)
                case (events.Expiry(et), events.Expiry(at)):
                    self._assert_transaction_equal(at, et)
                    self.assertIsNone(at.order_id)
                case (ee, ae):
                    self.assertEqual(ae, ee)

    def test_unknown_or_empty_book_event_raises_type_error(self):
        with self.assertRaises(TypeError):
            wire.to_message(events.StreamEvent('s', 1, 'XNYS', object()))
        with self.assertRaises(TypeError):
            wire.from_message(book_pb2.BookEvent(sequence=1, calendar_name='XNYS'))
        with self.assertRaises(TypeError):
            wire._from_number(book_pb2.Number())
        bad_order = wire.order_to_message(_order(_equity()))
        bad_order.ClearField('amount')
        with self.assertRaises(TypeError):
            wire.order_from_message(bad_order)

class ComponentIsolationTests(ZiplinePlutoFixture):
    """Builds controller, broker side, strategy runtime and metrics consumer independently from their own inputs + bus."""

    def _run_isolated(self, name, modules, *, tracker_wrapper=None):
        alias = 'isolated_{}_{}'.format(name, next(RUNS))
        stp, eng_stp, path_ = _setup_run_inputs(self._pluto_tempdir, alias, self._environ, modules, name)

        calendar_name = 'XNYS'
        calendar = cu.get_calendar_in_range(calendar_name, stp.start, stp.end)
        uni = uni_core.get_universe(stp.trading_universe, self._pluto_tempdir, caching.InMemoryCache(), stp.environ)

        # one SerializingBus behind four per-component facades: only protobuf bytes cross
        inner = RecordingBus()
        serialising = SerializingBus(inner, phases.codec())
        controller_bus = _ComponentBus(serialising)
        broker_bus = _ComponentBus(serialising)
        runtime_bus = _ComponentBus(serialising)
        metrics_bus = _ComponentBus(serialising)
        facades = (controller_bus, broker_bus, runtime_bus, metrics_bus)

        # 1. Strategy runtime: built from its own directory, mode, running behavior and bus (never StrategyManager)
        controllable = in_memory.InMemoryControllableStub(
            self._pluto_tempdir, 'backtesting', runtime_bus, running_behavior.Blocking())
        client = test_utils.TestClient(self._pluto_tempdir, controllable)
        process = client.add_strategy(stp, alias, path_)

        # 2. Broker side: own DataPortal, own market, own StrategyManager; only learns process_id (never StrategyStub)
        broker_dp = _make_data_portal(uni, calendar)
        market = market_simulation.MarketSimulation(eng_stp, stp.data_frequency)
        market.add_bar_data(broker_dp, asset_restrictions.NoRestrictions())
        manager = process_manager.StrategyManager(uni.asset_finder, stp, bus=broker_bus)
        manager.add_data_portal(calendar_name, broker_dp)
        manager.add_ledger(calendar_name)
        manager.add_blotter(calendar_name, simulation_blotter.SimulationBlotter(eng_stp))
        manager.attach_market(market)
        manager.add_strategy(types.SimpleNamespace(process_id=process.process_id))

        # 3. Metrics consumer: built from start_dt, capital, tracker and its own bus facade (never BrokerService)
        loop = simulation_loop.SimulationLoop(stp.start, stp.end, stp.data_frequency)
        loop.add_clock(calendar_name)
        benchmark_source = source.SimulationBenchmarkSource(calendar, calendar.sessions, uni.benchmark, 150)
        tracker = performance.PerformanceTracker(benchmark_source, calendar.sessions, stp.capital, calendar)
        if tracker_wrapper is not None:
            tracker = tracker_wrapper(tracker)
        metrics = metrics_consumer.StreamMetrics(loop.start_dt, stp.capital, tracker)
        metrics.subscribe(metrics_bus)

        # 4. Controller: own DataPortal, own behavior, its own bus facade (never StrategyManager, Broker, Metrics, Runtime)
        controller_dp = _make_data_portal(uni, calendar)
        behavior = simulation_behavior.SimulationControllerBehavior(stp.data_frequency)
        behavior.add_data_portal(calendar_name, controller_dp)
        ctl = controller.Controller(controller_bus, behavior)

        def snapshot_components():
            """Build roots and watched internals after the run so lazily populated state (e.g. replica.ledgers) is included."""
            broker = manager.broker
            broker_watched = [
                ('manager', manager),
                ('participant', manager._participant),
                ('broker', broker),
                ('books', broker._books),
                ('market', market),
            ]
            for cal, ledger in sorted(broker._ledgers.items()):
                broker_watched.append(('ledger_' + cal, ledger))
                broker_watched.append(('position_tracker_' + cal, ledger.position_tracker))
            for cal, blotter in sorted(broker._blotters.items()):
                broker_watched.append(('blotter_' + cal, blotter))

            runtime_watched = [
                ('controllable', controllable),
                ('servicer', controllable._servicer),
                ('inner_controllable', controllable._servicer._controllable),
                ('process', process),
            ] + [('endpoint_' + pid, ep) for pid, ep in sorted(controllable._endpoints.items())]

            metrics_watched = [
                ('metrics', metrics),
                ('tracker', tracker),
                ('replica', metrics.replica),
            ]
            for cal, ledger in sorted(metrics.replica.ledgers.items()):
                metrics_watched.append(('replica_ledger_' + cal, ledger))
                metrics_watched.append(('replica_position_tracker_' + cal, ledger.position_tracker))

            return {
                'controller': (
                    [ctl, behavior, loop],
                    [('controller', ctl), ('behavior', behavior), ('driver', ctl._driver), ('loop', loop)],
                ),
                'broker': (
                    [manager, manager._participant, broker, market],
                    broker_watched,
                ),
                'runtime': (
                    [controllable, process],
                    runtime_watched,
                ),
                'metrics': (
                    [metrics, tracker],
                    metrics_watched,
                ),
            }

        return loop, ctl, metrics, tracker, inner, serialising, snapshot_components, facades, alias

    def test_reachability_check_catches_direct_and_closure_references(self):
        bus = InMemoryBus()
        f1, f2 = _ComponentBus(bus), _ComponentBus(bus)
        comp_a = types.SimpleNamespace(bus=f1)
        comp_b = types.SimpleNamespace(bus=f2, items=[])
        components = {
            'a': ([comp_a], [('root', comp_a)]),
            'b': ([comp_b], [('root', comp_b), ('items', comp_b.items)]),
        }

        _assert_isolated(self, components, (f1, f2))

        # negative control 1: direct attribute reference
        comp_a.leaked = comp_b
        with self.assertRaisesRegex(AssertionError, r'a reaches b\.root'):
            _assert_isolated(self, components, (f1, f2))
        del comp_a.leaked

        # negative control 2: reference hidden inside a closure
        comp_a.callback = lambda: comp_b
        with self.assertRaisesRegex(AssertionError, r'a reaches b\.root'):
            _assert_isolated(self, components, (f1, f2))
        del comp_a.callback

        # negative control 3: bound builtin/C method holding another component's mutable container
        comp_a.cb = comp_b.items.append
        with self.assertRaisesRegex(AssertionError, r'a reaches b\.items'):
            _assert_isolated(self, components, (f1, f2))
        del comp_a.cb

        # negative control 4: reference stashed on a function's __dict__
        def fn():
            return None
        fn.leaked = comp_b
        comp_a.fn = fn
        with self.assertRaisesRegex(AssertionError, r'a reaches b\.root'):
            _assert_isolated(self, components, (f1, f2))
    @parameterized.expand([
        ('buy_and_hold', examples.EXAMPLE_MODULES),
        ('dividends', SCENARIO_MODULES),
        ('cancel_orders', SCENARIO_MODULES),
    ])
    def test_isolated_components_match_standard_run_exactly(self, name, modules):
        loop, ctl, metrics, tracker, inner, serialising, snapshot_components, facades, _ = self._run_isolated(name, modules)
        for _ in loop.start(ctl):
            pass
        metrics.raise_if_failed()
        isolated_frame = tracker.frame()

        # every message crossing between components was protobuf bytes
        self.assertGreater(len(inner.published), 0)
        self.assertTrue(all(isinstance(payload, bytes) for _, _, payload in inner.published))
        self.assertEqual(serialising.dead_letters(), ())

        # after the whole run, no component holds any transitive reference to any other component
        components = snapshot_components()
        self.assertTrue(any(label.startswith('replica_ledger_') for label, _ in components['metrics'][1]))
        _assert_isolated(self, components, facades)
        # exact parity with the standard harness run
        ref_alias = 'ref_{}_{}'.format(name, next(RUNS))
        reference_frame = _run(
            self._pluto_tempdir, ref_alias, self._environ, modules={ref_alias: modules[name]}).frame()
        self.assertTrue((reference_frame.index == isolated_frame.index).all())
        self.assertEqual(sorted(reference_frame.columns), sorted(isolated_frame.columns))
        self.assertEqual(test_utils.frame_errors(reference_frame, isolated_frame), [])

    def test_in_memory_stub_passed_manager_keeps_only_the_bus(self):
        # the in-process harness passes StrategyManager to InMemoryControllableStub; only .bus may be retained
        stp, _, path_ = _setup_run_inputs(
            self._pluto_tempdir, 'compat', self._environ, examples.EXAMPLE_MODULES, 'buy_and_hold')
        uni = uni_core.get_universe(stp.trading_universe, self._pluto_tempdir, caching.InMemoryCache(), stp.environ)
        bus = SerializingBus(InMemoryBus(), phases.codec())
        manager = process_manager.StrategyManager(uni.asset_finder, stp, bus=bus)

        controllable = in_memory.InMemoryControllableStub(
            self._pluto_tempdir, 'backtesting', manager, running_behavior.Blocking())
        alias = 'compat_{}'.format(next(RUNS))
        process = test_utils.TestClient(self._pluto_tempdir, controllable).add_strategy(stp, alias, path_)

        reached = _reachable([controllable, process], stop_at=(bus,))
        self.assertNotIn(id(manager), reached)
        self.assertNotIn(id(manager.broker), reached)
        self.assertNotIn(id(manager._participant), reached)

    def test_in_memory_stub_rejects_non_bus_argument(self):
        for bad in (None, object(), types.SimpleNamespace(bus='not-a-bus')):
            with self.subTest(bad=bad), self.assertRaises(TypeError):
                in_memory.InMemoryControllableStub(
                    self._pluto_tempdir, 'backtesting', bad, running_behavior.Blocking())

    def test_isolated_failing_metrics_stops_controller_via_bus(self):
        calls = []

        def wrap(tracker):
            original = tracker.end_of_session

            def failing_end_of_session(dt, calendar_name, ledger):
                calls.append(dt)
                if len(calls) == 5:
                    raise RuntimeError('isolated tracker failure')
                return original(dt, calendar_name, ledger)

            tracker.end_of_session = failing_end_of_session
            return tracker

        loop, ctl, metrics, _, inner, serialising, snapshot_components, facades, _ = self._run_isolated(
            'market_orders', SCENARIO_MODULES, tracker_wrapper=wrap)
        with self.assertRaisesRegex(
                metrics_consumer.MetricsError,
                r'metrics consumer failed at event \d+ of the stream of the book: RuntimeError: isolated tracker failure'):
            for _ in loop.start(ctl):
                pass

        self.assertEqual(len(calls), 5)
        self.assertEqual(inner.topics().get(phases.METRICS_FAILED_TOPIC), 1)
        self.assertTrue(all(isinstance(payload, bytes) for _, _, payload in inner.published))
        self.assertEqual(serialising.dead_letters(), ())
        _assert_isolated(self, snapshot_components(), facades)

if __name__ == '__main__':
    unittest.main()
