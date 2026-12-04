from numpy import testing
import numpy as np

from pluto import backtest
from pluto.setup import layout

from pluto.control.loop import simulation_loop
from pluto.control.controller import behavior as bv

from pluto.finance.metrics import performance

# columns holding lists of dicts, compared after _normalize
LIST_COLUMNS = ('positions', 'orders', 'transactions')

# identifiers: random uuids (id, order_id) and the strategy session id that
# Pluto appends to its orders ('' for zipline's own TradingAlgorithm)
_ID_FIELDS = {'id', 'order_id', 'session_id'}


def _sid(value):
    return int(getattr(value, 'sid', value))


def _normalize(items):
    """List of order/transaction/position dicts -> sorted list of plain dicts
    (assets as sids, identifiers dropped)."""
    out = []
    for item in items:
        d = {}
        for k, v in item.items():
            if k in _ID_FIELDS:
                continue
            d[k] = _sid(v) if k in ('sid', 'asset') else v
        out.append(d)
    return sorted(out, key=lambda d: (d.get('sid', d.get('asset')),
                                      str(d.get('dt')),
                                      float(d.get('amount') or 0)))


def _values_equal(desired, actual, rtol=0.0, atol=0.0):
    if isinstance(desired, (float, np.floating)) or isinstance(actual, (float, np.floating)):
        if desired is None or actual is None:
            return desired is None and actual is None
        return bool(np.isclose(float(actual), float(desired), rtol=rtol, atol=atol, equal_nan=True))
    return desired == actual


def _lists_equal(desired, actual, rtol=0.0, atol=0.0):
    desired, actual = _normalize(desired), _normalize(actual)
    if len(desired) != len(actual):
        return False
    for a, b in zip(desired, actual):
        if set(a) != set(b):
            return False
        if not all(_values_equal(a[k], b[k], rtol, atol) for k in a):
            return False
    return True


def compare_column(col, desired, actual, rtol=0.0, atol=0.0):
    """Compares one column of two daily result frames (pandas.Series of the
    same length). Returns None if they agree, else an error message.

    Numbers: numpy.testing.assert_allclose(nan_to_num(desired), actual, rtol,
    atol); rtol=atol=0 is exact equality. NaN in desired counts as 0 (Pluto's
    trackers report 0 where zipline reports NaN, e.g. the first day's
    volatility). LIST_COLUMNS: element by element after _normalize, same keys,
    numeric fields with rtol/atol. Anything else (timestamps, labels,
    booleans): exact equality.
    """
    if col in LIST_COLUMNS:
        bad = [i for i, (a, b) in enumerate(zip(desired, actual))
               if not _lists_equal(a, b, rtol, atol)]
        if bad:
            return '{}: {} rows differ, first row {}: desired={} actual={}'.format(
                col, len(bad), bad[0], _normalize(desired.iloc[bad[0]]), _normalize(actual.iloc[bad[0]]))
        return None
    try:
        des = desired.values.astype(float)
        act = actual.values.astype(float)
    except (TypeError, ValueError):
        bad = [i for i, (a, b) in enumerate(zip(desired, actual)) if not a == b]
        if bad:
            return '{}: {} rows differ, first row {}: desired={!r} actual={!r}'.format(
                col, len(bad), bad[0], desired.iloc[bad[0]], actual.iloc[bad[0]])
        return None
    try:
        testing.assert_allclose(np.nan_to_num(des), act, rtol=rtol, atol=atol, equal_nan=False)
    except AssertionError as e:
        return '{}: {}'.format(col, str(e).strip().splitlines()[:6])
    return None


def frame_errors(desired, actual, rtol=0.0, atol=0.0, columns=None):
    """Errors of the comparison of two daily result frames, column by column
    (compare_column; every column both have, or ``columns``), plus a row count
    error: an empty list if they agree."""
    if len(desired) != len(actual):
        return ['row count desired {} vs actual {}'.format(len(desired), len(actual))]

    if columns is None:
        columns = sorted(set(desired.columns) & set(actual.columns))

    return [e for e in (compare_column(col, desired[col], actual[col], rtol, atol)
                        for col in columns) if e]


class StrategyTester(object):
    """The run of `tests/test_pluto_examples.py`'s harness, which builds its components itself: it drives them as
    `pluto.backtest.run` does."""

    def __init__(self, process, universe, name, process_manager):
        self._process_manager = process_manager

    def run(self,
            loop: simulation_loop.SimulationLoop,
            benchmark_source,
            trading_sessions,
            market,
            controller_behavior: bv.AbstractControllerBehavior,
            capital_base,
            trading_calendar):
        tracker = performance.PerformanceTracker(benchmark_source, trading_sessions, capital_base, trading_calendar)
        backtest.drive(self._process_manager, market, loop, controller_behavior, tracker, capital_base)
        return tracker


class TestClient(object):
    def __init__(self, directory, controllable):
        """
        Parameters
        ----------
        directory: pathlib.Path, Pluto's root directory (`pluto.setup.layout`)
        """
        self._controllable = controllable
        self._directory = directory

    def add_strategy(self, stp, name, source_path):
        # the controllable reads the script from <root>/strategies/<name>.py
        layout.add_strategy_script(self._directory, name, source_path)
        return backtest.start_strategy(self._controllable, stp, name)
