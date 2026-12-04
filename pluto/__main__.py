"""The `pluto` command (dev/README.md, "Running a strategy"): `pluto ingest` fetches a universe's data, `pluto run`
backtests a strategy script on it and writes its daily performance."""
import contextlib
import hashlib
import os
import signal
import threading
import time

import click
import pandas as pd

from pluto import backtest
from pluto.bus import BusError
from pluto.setup import directory_setup

DEFAULT_ROOT = '~/.pluto'
DEFAULT_NATS_URL = os.environ.get('PLUTO_NATS_URL', 'nats://127.0.0.1:4222')

root_option = click.option(
    '--root', default=DEFAULT_ROOT, show_default=True,
    help="Pluto's directory: the stored strategy scripts and the ingested data.")


def _open_root(path):
    return backtest.open_root(os.path.expanduser(path))


def _utc_date(ctx, param, value):
    """The day of ``value`` as a UTC midnight (a time of day or a time zone is dropped, as `zipline run` does)."""
    try:
        ts = pd.Timestamp(value)
    except ValueError:
        ts = pd.NaT
    if ts is pd.NaT:
        raise click.BadParameter('{!r} is not a date (YYYY-MM-DD)'.format(value))
    return pd.Timestamp(ts.date(), tz='UTC')


@click.group()
def main():
    """Pluto: daily backtests of strategy scripts."""


@main.command()
@click.argument('universe', default='test', type=click.Choice(backtest.UNIVERSES))
@root_option
def ingest(universe, root):
    """Ingest the data of UNIVERSE (test: Zipline's example data, 9 US equities, daily bars, 2004 to 2014)."""
    root_dir = _open_root(root)
    backtest.ingest(root_dir, universe)
    click.echo('ingested {} into {}'.format(universe, root_dir.get_directory('data').path))


def _bus(kind, nats_url):
    if kind == 'memory':
        return None  # the run's own InMemoryBus
    from pluto.bus import SerializingBus
    from pluto.bus.jetstream import JetStreamLog
    from pluto.bus.log import LogBus
    from pluto.control import phases
    try:
        return SerializingBus(LogBus(JetStreamLog(url=nats_url, drop_on_close=True)), phases.codec())
    except BusError as error:
        raise click.ClickException('cannot use NATS JetStream at {}: {}'.format(nats_url, error))


@contextlib.contextmanager
def _interruptible():
    """Ctrl-C and SIGTERM (a supervisor, `timeout`) stop the run, so that the bus of the run is closed (a NATS stream
    deleted): the handler raises `KeyboardInterrupt` and sets the event it yields, which the run checks at each tick.
    Only the main thread can set handlers; the previous ones are restored."""
    stop = threading.Event()
    if threading.current_thread() is not threading.main_thread():
        yield stop
        return

    def interrupt(signum, frame):
        if stop.is_set():
            return  # stopping already: a second Ctrl-C must not cut short the cleanup (the NATS stream's deletion)
        stop.set()
        raise KeyboardInterrupt

    # a signal the process was started with ignored (a background job of a shell) stays ignored, as Python does for SIGINT
    previous = {signum: signal.signal(signum, interrupt) for signum in (signal.SIGINT, signal.SIGTERM)
                if signal.getsignal(signum) is not signal.SIG_IGN}
    try:
        yield stop
    finally:
        for signum, handler in previous.items():
            signal.signal(signum, handler)


@main.command()
@click.argument('strategy_file', type=click.Path(exists=True, dir_okay=False))
@click.option('-s', '--start', required=True, callback=_utc_date, help='First day of the backtest (YYYY-MM-DD).')
@click.option('-e', '--end', required=True, callback=_utc_date, help='Last day of the backtest (YYYY-MM-DD).')
@click.option('--capital-base', type=float, default=10e6, show_default=True, help='Starting cash.')
@click.option('--data-frequency', type=click.Choice(['daily', 'minute']), default='daily', show_default=True,
              help='Bar frequency; only daily is supported for now.')
@click.option('--profile', type=click.Choice(sorted(backtest.PROFILES)), default='zipline-default', show_default=True,
              help="The run's costs (commission and slippage): zipline-default are `zipline run`'s defaults, "
                   "zipline-examples those of Zipline's example tests.")
@click.option('-o', '--output', type=click.Path(dir_okay=False, writable=True), default=None,
              help='Write the daily performance frame to this file (a pandas pickle, as `zipline run -o`).')
@click.option('--universe', type=click.Choice(backtest.UNIVERSES), default='test', show_default=True,
              help='The data the strategy runs on.')
@root_option
@click.option('--bus', 'bus_kind', type=click.Choice(['memory', 'nats']), default='memory', show_default=True,
              help='The bus of the run: in memory, or a NATS JetStream stream (deleted at the end).')
@click.option('--nats-url', default=DEFAULT_NATS_URL, show_default=True, help='The NATS server of --bus nats.')
def run(strategy_file, start, end, capital_base, data_frequency, profile, output, universe, root, bus_kind, nats_url):
    """Backtest STRATEGY_FILE, a strategy script, from START to END through Pluto's controller, broker service and
    runtime, and print a summary of its results."""
    with open(strategy_file) as f:
        source = f.read()
    try:
        compile(source, strategy_file, 'exec')
    except SyntaxError as error:
        raise click.ClickException('{}:{}: {}'.format(strategy_file, error.lineno, error.msg))

    try:
        stp = backtest.new_setup(start, end, capital_base, profile=profile, universe=universe,
                                 data_frequency=data_frequency)
    except backtest.SetupError as error:
        raise click.ClickException(str(error))

    if output is not None and not os.path.isdir(os.path.dirname(os.path.abspath(output))):
        raise click.ClickException('the directory of {} does not exist'.format(output))

    root_dir = _open_root(root)
    if not backtest.ingested(root_dir, universe):
        raise click.ClickException('the {0} universe is not ingested in {1}: run `pluto ingest {0} --root {1}`'.format(
            universe, root))

    # stored under its name and its content: concurrent runs of two scripts with the same file name each run their own
    name = os.path.splitext(os.path.basename(strategy_file))[0]
    stored = '{}-{}'.format(name, hashlib.sha256(source.encode()).hexdigest()[:12])

    with _interruptible() as stop:
        directory_setup.add_strategy_script(root_dir, stored, strategy_file)
        bus = _bus(bus_kind, nats_url)
        completed = False
        close_error = None
        started = time.perf_counter()
        try:
            frame = backtest.run(root_dir, stored, stp, bus=bus, stop=stop)
            completed = True
        except backtest.SetupError as error:
            raise click.ClickException(str(error))
        except BusError as error:
            raise click.ClickException('the bus of the run failed: {}'.format(error))
        finally:
            if bus is not None:
                try:
                    bus.close()
                except BusError as error:
                    if completed:  # the results are complete: written below, then reported
                        close_error = error
                    else:
                        click.echo('closing the bus of the run reported: {}'.format(error), err=True)
        elapsed = time.perf_counter() - started

    if output is not None:
        frame.to_pickle(output)

    last = frame.iloc[-1]
    click.echo('{}: {} sessions from {} to {} in {:.1f} s'.format(
        name, len(frame), frame.index[0].date(), frame.index[-1].date(), elapsed))
    click.echo('total return {:.2%}, max drawdown {:.2%}, Sharpe {:.2f}, ending value {:,.2f}'.format(
        last['algorithm_period_return'], last['max_drawdown'], last['sharpe'], last['portfolio_value']))
    if output is not None:
        click.echo('daily performance written to {}'.format(output))
    if close_error is not None:
        raise click.ClickException('the run is complete, but closing its bus reported: {}'.format(close_error))


if __name__ == '__main__':
    main()
