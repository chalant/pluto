"""A daily backtest of one strategy script: the composition root of a run (`pluto run`, dev/README.md).

`run` builds each component of a run from its own inputs plus the bus of the run (dev/README.md, "What runs"): the
controller and its loop, the broker side (`StrategyManager`, the broker service, the market simulation), the strategy's
runtime and the metrics consumer, each with its own data portal on the universe's bundle. It drives the clock to the end,
waits for the metrics consumer to fold the book's last event and returns the daily performance frame
(`pluto.finance.metrics.performance`).

Costs are not the strategy's: a run takes them from a named profile (`PROFILES`; the vault's "Environment Profile", a
proposal). Supported today: daily bars, the `test` universe (Zipline's example data), one strategy per run.
"""
import os

import pandas as pd

from zipline.assets.assets import Equity, Future
from zipline.data import data_portal
from zipline.finance import asset_restrictions, commission, slippage
from zipline.finance.execution import LimitOrder, MarketOrder, StopLimitOrder, StopOrder

from pluto.control.controllable import running_behavior
from pluto.control.controller import controller, process_manager, simulation_behavior
from pluto.control.loop import simulation_loop
from pluto.control.processes import in_memory, processes
from pluto.data import caching
from pluto.data.bundles import test as test_bundle
from pluto.data.universes import core as uni_core
from pluto.finance.blotter import simulation_blotter
from pluto.finance.broker import broker_setup as bks
from pluto.finance.markets import market_simulation
from pluto.finance.metrics import consumer, performance
from pluto.setup import directory_setup, engine_setup, run_setup
from pluto.sources import benchmark_source
from pluto.trading_calendars import calendar_utils as cu

UNIVERSES = ('test',)
DATA_FREQUENCIES = ('daily',)  # minute mode is not checked against Zipline yet
CALENDAR = 'XNYS'
SESSION_ID = 'backtest'
BENCHMARK_WINDOW = 150  # the benchmark source's window, as in every run Pluto's results were checked on


class SetupError(ValueError):
    """A run that cannot start as asked: an unknown universe, profile or data frequency, dates out of order or outside
    the universe's data."""


def _zipline_examples_costs():
    """The costs Zipline's example tests use (its examples set them in `initialize`); the stored expected results of
    Pluto's examples are computed with them."""
    return (
        {'equity': commission.PerShare(cost=.0075, min_trade_cost=1.0), 'futures': commission.NoCommission()},
        {'equity': slippage.VolumeShareSlippage(), 'futures': slippage.NoSlippage()},
    )


# name -> the (commission models, slippage models) of a run, or None for `RunSetup`'s defaults, which are `zipline run`'s
PROFILES = {
    'zipline-default': None,
    'zipline-examples': _zipline_examples_costs,
}


def new_setup(start, end, capital_base, *, profile='zipline-default', universe='test', data_frequency='daily'):
    """The setup of a backtest from start to end (`pandas.Timestamp`s, UTC days) with ``capital_base`` and the costs of
    ``profile`` (a key of `PROFILES`). No leverage limit: today a script can set one (`set_max_leverage`); the owner wants
    it to be the environment's, not the script's (not built)."""
    if universe not in UNIVERSES:
        raise SetupError('unknown universe {!r}: supported {}'.format(universe, ', '.join(UNIVERSES)))
    if data_frequency not in DATA_FREQUENCIES:
        raise SetupError('data frequency {!r} is not supported: supported {}'.format(
            data_frequency, ', '.join(DATA_FREQUENCIES)))
    if profile not in PROFILES:
        raise SetupError('unknown profile {!r}: supported {}'.format(profile, ', '.join(PROFILES)))
    if end <= start:
        raise SetupError('the end ({}) must be after the start ({})'.format(end.date(), start.date()))

    stp = run_setup.RunSetup(SESSION_ID)
    stp.trading_universe = universe
    stp.data_frequency = data_frequency
    stp.start = start
    stp.end = end
    stp.capital = capital_base
    stp.max_leverage = None  # sent to the runtime, which does not apply it
    stp.clear_perf = True
    stp.remote_cache = False
    stp.tax_models = {}

    costs = PROFILES[profile]
    if costs is not None:
        stp.commission_models, stp.slippage_models = costs()

    fts = bks.FractionalTradeSetup()
    fts.asset_types = {Equity.__name__}
    fts.order_types = {MarketOrder.__name__}
    fts.minimal_fraction = 3
    fts.minimum_purchase = 1.0
    ts = bks.TradeSetup()
    ts.asset_types = {Equity.__name__, Future.__name__}
    ts.order_types = {StopOrder.__name__, LimitOrder.__name__, StopLimitOrder.__name__, MarketOrder.__name__}
    stp.fractional_trade_setup = fts
    stp.trade_setup = ts
    return stp


def open_root(path):
    """Pluto's directory at ``path`` (created if missing): strategy scripts and ingested data."""
    return directory_setup.create_directory(path)


def ingest(root, universe='test'):
    """Ingest the bundle of ``universe`` under ``root``."""
    if universe not in UNIVERSES:
        raise SetupError('unknown universe {!r}: supported {}'.format(universe, ', '.join(UNIVERSES)))
    with test_bundle.TestBundle(root) as bundle:
        bundle.ingest()


def ingested(root, universe='test'):
    path = os.path.join(root.get_directory('data').path, universe)
    return os.path.isdir(path) and bool(os.listdir(path))


def start_strategy(runtime, stp, name):
    """Initialize the strategy ``name`` (its script is in the root's strategy store) in ``runtime`` and start it; returns
    its process, which the broker side registers."""
    initializer = processes.ProcessInitializer(runtime)
    stp.fractional = initializer.initialize(stp, name).fractional
    return initializer.start(stp)


def drive(manager, market, loop, controller_behavior, tracker, capital_base, stop=None):
    """Run the clock of ``loop`` to its end with a controller on the bus of ``manager`` (the broker side, given the
    market), the metrics consumer calling ``tracker``; returns once the consumer has folded the book's last event.
    ``stop`` (a `threading.Event`): when set, the run stops at the next tick with `KeyboardInterrupt` (an interrupt
    can be lost where Python ignores exceptions, as in a finalizer: the flag is not)."""
    manager.attach_market(market)

    metrics = consumer.StreamMetrics(loop.start_dt, capital_base, tracker)
    metrics.subscribe(manager.bus)

    ctl = controller.Controller(manager.bus, controller_behavior)
    try:
        for _ in loop.start(ctl):
            if stop is not None and stop.is_set():
                raise KeyboardInterrupt
        metrics.drain(manager.broker.sequence, ctl.phase_timeout)
    finally:
        ctl.close()
        metrics.close()


def _data_portal(uni, calendar):
    last_session = calendar.last_session
    return data_portal.DataPortal(
        asset_finder=uni.asset_finder,
        trading_calendar=calendar,
        first_trading_day=calendar.first_session,
        equity_minute_reader=uni.equity_minute_bar_reader,
        equity_daily_reader=uni.equity_daily_bar_reader,
        adjustment_reader=uni.adjustment_reader,
        last_available_session=last_session,
        last_available_minute=calendar.session_last_minute(last_session))


def _utc(dt):
    dt = pd.Timestamp(dt)
    return dt.tz_localize('UTC') if dt.tzinfo is None else dt.tz_convert('UTC')


def _data_range(uni):
    """From the universe's first trading day to the last day an asset of it trades (the bar files may go further, with
    nothing trading)."""
    finder = uni.asset_finder
    last_trade = max(asset.end_date for asset in finder.retrieve_all(finder.sids))
    return _utc(uni.first_trading_day), min(_utc(uni.last_available_dt), _utc(last_trade))


def run(root, name, stp, bus=None, stop=None):
    """Backtest the strategy ``name`` (stored in ``root`` with `directory_setup.add_strategy_script`) with the setup
    ``stp`` (`new_setup`) on ``bus`` (an `InMemoryBus` by default); returns the daily performance frame."""
    uni = uni_core.get_universe(stp.trading_universe, root, caching.InMemoryCache(), stp.environ)
    first, last = _data_range(uni)
    if stp.start < first or stp.end > last:
        raise SetupError('the {} universe has data from {} to {}; the run asks for {} to {}'.format(
            stp.trading_universe, first.date(), last.date(), stp.start.date(), stp.end.date()))
    if stp.environ is None:
        stp.environ = uni.environ

    calendar = cu.get_calendar_in_range(CALENDAR, stp.start, stp.end)

    eng_stp = engine_setup.EngineSetup()
    eng_stp.slippage_models = {Equity: stp.slippage_models['equity'], Future: stp.slippage_models['futures']}
    eng_stp.commission_models = {Equity: stp.commission_models['equity'], Future: stp.commission_models['futures']}

    manager = process_manager.StrategyManager(uni.asset_finder, stp, bus=bus)
    manager.add_data_portal(CALENDAR, _data_portal(uni, calendar))
    manager.add_ledger(CALENDAR)
    manager.add_blotter(CALENDAR, simulation_blotter.SimulationBlotter(eng_stp))

    market = market_simulation.MarketSimulation(eng_stp, stp.data_frequency)
    market.add_bar_data(_data_portal(uni, calendar), asset_restrictions.NoRestrictions())

    behavior = simulation_behavior.SimulationControllerBehavior(stp.data_frequency)
    behavior.add_data_portal(CALENDAR, _data_portal(uni, calendar))

    loop = simulation_loop.SimulationLoop(stp.start, stp.end, stp.data_frequency)
    loop.add_clock(CALENDAR)

    runtime = in_memory.InMemoryControllableStub(root, 'backtesting', manager.bus, running_behavior.Blocking())
    try:
        manager.add_strategy(start_strategy(runtime, stp, name))
        tracker = performance.PerformanceTracker(
            benchmark_source.SimulationBenchmarkSource(calendar, calendar.sessions, uni.benchmark, BENCHMARK_WINDOW),
            calendar.sessions,
            stp.capital,
            calendar)
        drive(manager, market, loop, behavior, tracker, stp.capital, stop)
    finally:
        runtime.close()
        manager.close()
    return tracker.frame()
