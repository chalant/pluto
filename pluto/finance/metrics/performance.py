"""The daily performance of a run: one packet per session, Zipline's daily packet plus its cumulative risk metrics.

The metrics consumer (`pluto.finance.metrics.consumer.StreamMetrics`) calls the tracker with its copy of the book's ledger at
the observation points (start of session, end of bar, end of session); the tracker runs Pluto's metric set
(`pluto.finance.metrics.pluto_metrics`) on it and adds the risk metrics Zipline computes over the returns so far (volatility,
alpha, beta, Sharpe, Sortino, maximum drawdown, with empyrical, on expanding windows) and the benchmark's. `frame()` is the
result of the run: one row per session, the columns of Zipline's performance frame.
"""
import numpy as np
import pandas as pd

import empyrical as ep

from pluto.finance import metrics as mtr


def _zero_if_nan(value):
    if np.isnan(value):
        return 0.0
    return value


class PerformanceTracker(object):
    def __init__(self, benchmark_source, trading_sessions, capital_base, trading_calendar):
        """
        Parameters
        ----------
        benchmark_source: pluto.sources.benchmark_source.SimulationBenchmarkSource
            The benchmark's daily returns over ``trading_sessions``.
        trading_sessions: pandas.DatetimeIndex
            The sessions of the run, one packet each.
        capital_base: float
        trading_calendar: exchange_calendars.ExchangeCalendar
            The calendar of the sessions (the open of each session is its packet's ``period_open``).
        """
        self._trading_calendar = trading_calendar
        self._daily_perfs = []
        self._session_idx = 0
        self._algo_daily_returns = np.zeros(len(trading_sessions))

        benchmark_returns = benchmark_source.daily_returns_series
        self._benchmark_period_return = (np.cumprod(1 + benchmark_returns.values) - 1)
        self._benchmark_volatility = (benchmark_returns.expanding(2).std(ddof=1) * np.sqrt(252)).values
        self._benchmark_returns = benchmark_returns.values

        self._metrics = mtr.pluto_metrics()
        self._first_session = trading_sessions[0]
        self._first_open_session = None
        self._capital_base = capital_base
        self._initialized = False
        self._num_sessions = len(trading_sessions)

    def start_of_session(self, ts, calendar_name, ledger):
        # the daily packet's period_open: the session's execution open, as
        # zipline's MetricsTracker.handle_market_open
        calendar = self._trading_calendar
        self._first_open_session = calendar.session_first_minute(
            ts.tz_localize(None) if ts.tzinfo is not None else ts)

        if not self._initialized:
            for metric in self._metrics:
                metric.initialization(
                    first_session=ts,
                    ledger=ledger)
            self._initialized = True

        for metric in self._metrics:
            metric.start_of_session(
                dt=ts,
                session=ts,
                ledger=ledger)

    def end_of_bar(self, ts, calendar_name, ledger):
        first_session = self._first_session

        perf = {
            'period_start': first_session,
            'period_end': ts,
            'capital_base': self._capital_base,
            'daily_perf': {
                'period_open': self._first_open_session,
                'period_close': ts,
            },
            'cumulative_perf': {
                'period_open': first_session,
                'period_close': ts,
            },
            'progress': None,
            'cumulative_risk_metrics': {},
        }

        for metric in self._metrics:
            metric.end_of_session(
                dt=ts,
                packet=perf,
                ledger=ledger)

        daily_perf = perf.get('daily_perf', None)
        daily_perf.update(perf['cumulative_risk_metrics'])

        cum_perf = perf['cumulative_perf']
        cum_perf.pop('period_close')
        cum_perf.pop('period_open')
        cum_perf.pop('capital_used')
        cum_perf.pop('starting_exposure')
        cum_perf.pop('ending_exposure')
        cum_perf.pop('starting_value')
        cum_perf.pop('starting_cash')
        cum_perf.pop('returns')
        cum_perf.pop('pnl')

        daily_perf.update(cum_perf)

        session_idx = self._session_idx

        self._algo_daily_returns[session_idx] = daily_perf['returns']

        daily_perf['benchmark_period_return'] = self._benchmark_period_return[session_idx]
        daily_perf['benchmark_volatility'] = _zero_if_nan(self._benchmark_volatility[session_idx])

        self._session_idx += 1

        algo_returns = self._algo_daily_returns[:session_idx + 1]

        a, b = ep.alpha_beta_aligned(
            algo_returns,
            self._benchmark_returns[:session_idx + 1],
        )

        daily_perf['algo_volatility'] = _zero_if_nan(ep.annual_volatility(algo_returns))
        daily_perf['alpha'] = _zero_if_nan(a)
        daily_perf['beta'] = _zero_if_nan(b)

        daily_perf['sharpe'] = _zero_if_nan(ep.sharpe_ratio(algo_returns))
        daily_perf['sortino'] = _zero_if_nan(ep.sortino_ratio(algo_returns))
        daily_perf['max_drawdown'] = ep.max_drawdown(algo_returns)

        self._daily_perfs.append(daily_perf)

    def end_of_session(self, ts, calendar_name, ledger):
        if self._session_idx < self._num_sessions:
            self.end_of_bar(ts, calendar_name, ledger)

    def frame(self):
        """The daily packets as a DataFrame indexed by period_close."""
        daily_perfs = self._daily_perfs

        daily_dts = pd.DatetimeIndex([p['period_close'] for p in daily_perfs], tz='UTC')

        return pd.DataFrame(daily_perfs, index=daily_dts)
