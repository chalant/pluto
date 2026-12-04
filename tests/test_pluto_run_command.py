"""`pluto run`: a strategy script run from the command line gives Zipline's results.

Each example run through the command (in-process, with click's runner) writes a daily performance frame equal at rtol=0,
atol=0 to the stored results of Zipline's own run of it, the ones `tests/test_pluto_examples.py` checks the test harness
against; the examples' costs are those of Zipline's example tests (`--profile zipline-examples`). Also: `python -m pluto`
as a process, Ctrl-C and SIGTERM, the run over NATS JetStream (and its stream deleted, also when interrupted), the stored
script of a name (also two runs at once), dates, and the user errors (a message, an exit code, no traceback).
"""
import asyncio
import hashlib
import os
import signal
import subprocess
import sys
import tempfile
import textwrap
import threading
import time
import unittest
from unittest import mock

import pandas as pd
from click.testing import CliRunner
from parameterized import parameterized

from zipline.assets import Equity, Future
from zipline.finance.blotter import SimulationBlotter
from zipline.utils import cache

from pluto import backtest, examples
from pluto.__main__ import main
from pluto.bus import BusError, InMemoryBus
from pluto.setup import directory_setup
from pluto.test_utils import test_utils

from tests import nats_support
from tests.test_pluto_examples import NEW_PANDAS_VERSION, ZIPLINE_ONLY

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

BUYS_AAPL = textwrap.dedent('''\
    from pluto.api import *


    def initialize(context):
        context.done = False


    def handle_data(context, data):
        if not context.done:
            order(symbol('AAPL'), 100)
            context.done = True
    ''')

DOES_NOTHING = textwrap.dedent('''\
    def initialize(context):
        pass


    def handle_data(context, data):
        pass
    ''')


def _default_signals():
    """In a child: Ctrl-C and SIGTERM as a terminal gives them, whatever the test process was started with."""
    signal.signal(signal.SIGINT, signal.SIG_DFL)
    signal.signal(signal.SIGTERM, signal.SIG_DFL)


def _day(ts):
    return pd.Timestamp(ts).strftime('%Y-%m-%d')


class _Command(object):
    """A root with the test universe ingested, and the command run in it."""

    @classmethod
    def setUpClass(cls):
        cls._tmp = tempfile.TemporaryDirectory(prefix='pluto_run_')
        cls.root = os.path.join(cls._tmp.name, 'root')
        result = CliRunner().invoke(main, ['ingest', 'test', '--root', cls.root])
        assert result.exit_code == 0, result.output
        cls.expected = cache.dataframe_cache(
            os.path.join(cls.root, 'data', 'test', 'example_data', 'expected_perf', NEW_PANDAS_VERSION),
            serialization='pickle')

    @classmethod
    def tearDownClass(cls):
        cls._tmp.cleanup()

    def invoke(self, *args, root=None):
        return CliRunner().invoke(main, ['run', *args, '--root', root or self.root])

    def run_frame(self, script, start, end, *args, root=None):
        """The frame the command wrote for ``script`` (fails the test if the command failed)."""
        output = os.path.join(self._tmp.name, 'out-{}.pkl'.format(self.id()))
        result = self.invoke(script, '-s', start, '-e', end, '-o', output, *args, root=root)
        self.assertEqual(result.exit_code, 0, result.output)
        self.assertIn('daily performance written to', result.output)
        return pd.read_pickle(output)

    def assert_user_error(self, result, *fragments):
        self.assertNotEqual(result.exit_code, 0, result.output)
        self.assertIsInstance(result.exception, SystemExit)
        self.assertNotIn('Traceback', result.output)
        for fragment in fragments:
            self.assertIn(fragment, result.output)

    def write_script(self, directory, name, source):
        folder = os.path.join(self._tmp.name, directory)
        os.makedirs(folder, exist_ok=True)
        path = os.path.join(folder, name)
        with open(path, 'w') as f:
            f.write(source)
        return path

    def start_process(self, script, start, end, *args):
        return subprocess.Popen(
            [sys.executable, '-m', 'pluto', 'run', script, '-s', start, '-e', end, '--root', self.root, *args],
            cwd=REPO, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, preexec_fn=_default_signals)

    def interrupt(self, signum, *args, while_running=None, twice=False):
        """Starts the longest run of the universe and signals it once it is under way (its script stored, which happens
        after the handlers are set; ``while_running`` is called first; ``twice``: the signal again 0.2 s later, as a
        second Ctrl-C); the run must stop with click's "Aborted!"."""
        with open(examples.EXAMPLE_MODULES['buy_and_hold'][1]) as f:
            source = f.read() + '\n# {}\n'.format(self.id())
        script = self.write_script('interrupted', 'long_run.py', source)
        stored = os.path.join(self.root, 'strategies', 'long_run-{}.py'.format(
            hashlib.sha256(source.encode()).hexdigest()[:12]))
        process = self.start_process(script, '2004-01-02', '2014-12-31', *args)
        deadline = time.monotonic() + 120
        while not os.path.exists(stored) and process.poll() is None and time.monotonic() < deadline:
            time.sleep(0.1)
        time.sleep(1)
        self.assertIsNone(process.poll(), 'the run ended before it was interrupted')
        if while_running is not None:
            while_running()
        process.send_signal(signum)
        if twice:
            time.sleep(0.2)
            process.send_signal(signum)
        _, stderr = process.communicate(timeout=60)
        self.assertNotEqual(process.returncode, 0, stderr)
        self.assertIn('Aborted', stderr)


class RunCommandTests(_Command, unittest.TestCase):
    @parameterized.expand(sorted(examples.EXAMPLE_MODULES))
    def test_an_example_gives_zipline_results(self, name):
        args, script = examples.EXAMPLE_MODULES[name]
        options = ['--capital-base', repr(args['capital_base']), '--profile', 'zipline-examples']

        actual = self.run_frame(script, _day(args['start']), _day(args['end']), *options)
        desired = self.expected[name]

        self.assertTrue((desired.index == actual.index).all())
        self.assertEqual(test_utils.frame_errors(desired, actual), [])
        self.assertEqual(set(actual.columns) - set(desired.columns), set())
        self.assertEqual(set(desired.columns) - set(actual.columns), ZIPLINE_ONLY[name])

    def test_the_default_costs_are_zipline_runs_and_the_profile_is_applied(self):
        """Without --profile the cost models are those `zipline run` uses (Zipline's blotter defaults); another profile
        changes the run's results."""
        stp = backtest.new_setup(pd.Timestamp('2008-01-01', tz='UTC'), pd.Timestamp('2008-03-01', tz='UTC'), 1e7)
        zipline_defaults = SimulationBlotter()
        for kind, asset_type in (('equity', Equity), ('futures', Future)):
            self.assertEqual(repr(stp.commission_models[kind]), repr(zipline_defaults.commission_models[asset_type]))
            self.assertEqual(repr(stp.slippage_models[kind]), repr(zipline_defaults.slippage_models[asset_type]))

        script = examples.EXAMPLE_MODULES['buy_and_hold'][1]
        default = self.run_frame(script, '2008-01-01', '2008-03-01')
        examples_costs = self.run_frame(script, '2008-01-01', '2008-03-01', '--profile', 'zipline-examples')
        self.assertNotEqual(default['ending_cash'].iloc[-1], examples_costs['ending_cash'].iloc[-1])

    def test_python_dash_m_pluto_runs_a_strategy(self):
        script = self.write_script('module', 'buys_aapl.py', BUYS_AAPL)
        process = subprocess.run(
            [sys.executable, '-m', 'pluto', 'run', script, '-s', '2008-01-01', '-e', '2008-01-31', '--root', self.root],
            cwd=REPO, capture_output=True, text=True, timeout=300)
        self.assertEqual(process.returncode, 0, process.stderr)
        self.assertRegex(process.stdout, r'buys_aapl: 21 sessions from 2008-01-02 to 2008-01-31')

    def test_a_script_run_again_and_another_script_of_the_same_name(self):
        """The same file twice gives the same frame; a different script with the same file name runs the new one."""
        buys = self.write_script('a', 'strategy.py', BUYS_AAPL)
        idle = self.write_script('b', 'strategy.py', DOES_NOTHING)

        first = self.run_frame(buys, '2008-01-01', '2008-02-01')
        again = self.run_frame(buys, '2008-01-01', '2008-02-01')
        other = self.run_frame(idle, '2008-01-01', '2008-02-01')

        self.assertEqual(test_utils.frame_errors(first, again), [])
        self.assertEqual(first['longs_count'].iloc[-1], 1)
        self.assertEqual(other['longs_count'].max(), 0)

    def test_two_runs_at_once_of_scripts_with_the_same_file_name(self):
        buys = self.write_script('at_once_a', 'strategy.py', BUYS_AAPL)
        idle = self.write_script('at_once_b', 'strategy.py', DOES_NOTHING)
        outputs = [os.path.join(self._tmp.name, 'at_once_{}.pkl'.format(i)) for i in (0, 1)]
        processes = [self.start_process(script, '2008-01-01', '2008-02-01', '-o', output)
                     for script, output in zip((buys, idle), outputs)]
        for process in processes:
            _, stderr = process.communicate(timeout=300)
            self.assertEqual(process.returncode, 0, stderr)

        self.assertEqual(pd.read_pickle(outputs[0])['longs_count'].iloc[-1], 1)
        self.assertEqual(pd.read_pickle(outputs[1])['longs_count'].max(), 0)

    @parameterized.expand([('ctrl_c', signal.SIGINT), ('sigterm', signal.SIGTERM)])
    def test_a_run_stops_on(self, _, signum):
        self.interrupt(signum)

    def test_a_run_whose_stop_is_set_stops_at_the_next_tick(self):
        """The stop event the handlers set ends a run even where the interrupt itself was lost."""
        root = backtest.open_root(self.root)
        directory_setup.add_strategy_script(root, 'stopped', examples.EXAMPLE_MODULES['buy_and_hold'][1])
        stp = backtest.new_setup(pd.Timestamp('2008-01-01', tz='UTC'), pd.Timestamp('2008-12-31', tz='UTC'), 1e7)
        stop = threading.Event()
        stop.set()
        with self.assertRaises(KeyboardInterrupt):
            backtest.run(root, 'stopped', stp, stop=stop)

    def test_dates_are_days(self):
        """A time of day and a time zone are dropped: the run ends on the day written."""
        frame = self.run_frame(examples.EXAMPLE_MODULES['buy_and_hold'][1], '2008-01-01', '2008-01-31T20:00-05:00')
        self.assertEqual(len(frame), 21)
        self.assertEqual(frame.index[-1].date(), pd.Timestamp('2008-01-31').date())

    def test_results_are_written_when_only_closing_the_bus_fails(self):
        class FailingClose(InMemoryBus):
            def close(self):
                super().close()
                raise BusError('the server did not delete the stream')

        script = examples.EXAMPLE_MODULES['buy_and_hold'][1]
        output = os.path.join(self._tmp.name, 'failing_close.pkl')
        with mock.patch('pluto.__main__._bus', lambda kind, url: FailingClose()):
            result = self.invoke(script, '-s', '2008-01-01', '-e', '2008-02-01', '-o', output)

        self.assert_user_error(result, 'the run is complete', 'the server did not delete the stream')
        self.assertEqual(len(pd.read_pickle(output)), 22)

    def test_user_errors(self):
        script = examples.EXAMPLE_MODULES['buy_and_hold'][1]
        broken = self.write_script('broken', 'broken.py', 'def initialize(context):\n    return (\n')

        with self.subTest('not ingested'):
            empty_root = os.path.join(self._tmp.name, 'empty_root')
            self.assert_user_error(
                self.invoke(script, '-s', '2008-01-01', '-e', '2008-02-01', root=empty_root),
                'not ingested', 'pluto ingest test')
        with self.subTest('minute'):
            self.assert_user_error(
                self.invoke(script, '-s', '2008-01-01', '-e', '2008-02-01', '--data-frequency', 'minute'),
                "data frequency 'minute' is not supported")
        with self.subTest('missing file'):
            self.assert_user_error(
                self.invoke(os.path.join(self._tmp.name, 'nope.py'), '-s', '2008-01-01', '-e', '2008-02-01'),
                'does not exist')
        with self.subTest('syntax error'):
            self.assert_user_error(
                self.invoke(broken, '-s', '2008-01-01', '-e', '2008-02-01'), 'broken.py:', 'was never closed')
        with self.subTest('end before start'):
            self.assert_user_error(
                self.invoke(script, '-s', '2008-02-01', '-e', '2008-01-01'), 'must be after the start')
        with self.subTest('outside the data'):
            self.assert_user_error(
                self.invoke(script, '-s', '2001-01-01', '-e', '2001-02-01'), 'the test universe has data from')
        with self.subTest('after the last trade'):
            self.assert_user_error(
                self.invoke(script, '-s', '2015-02-02', '-e', '2015-03-02'), 'to 2014-12-31')
        with self.subTest('not a date'):
            self.assert_user_error(
                self.invoke(script, '-s', 'yesterday-ish', '-e', '2008-02-01'), 'is not a date')
        with self.subTest('an empty date'):
            self.assert_user_error(self.invoke(script, '-s', '', '-e', '2008-02-01'), 'is not a date')
        with self.subTest('no output directory'):
            started = time.perf_counter()
            self.assert_user_error(
                self.invoke(script, '-s', '2004-01-02', '-e', '2014-12-31', '-o',
                            os.path.join(self._tmp.name, 'nope', 'out.pkl')),
                'does not exist')
            self.assertLess(time.perf_counter() - started, 5)  # refused before the run


@nats_support.needs_server
class RunCommandOverNatsTests(_Command, unittest.TestCase):
    """The same run with the bus of the run on a NATS JetStream stream gives the same frame."""

    def test_a_run_over_nats_gives_the_in_memory_frame(self):
        script = examples.EXAMPLE_MODULES['buy_and_hold'][1]
        in_memory = self.run_frame(script, '2008-01-01', '2008-04-01')
        over_nats = self.run_frame(script, '2008-01-01', '2008-04-01', '--bus', 'nats')
        self.assertEqual(test_utils.frame_errors(in_memory, over_nats), [])

    @parameterized.expand([('once', False), ('twice', True)])
    def test_an_interrupted_run_deletes_its_stream(self, _, twice):
        before = _stream_names()
        during = set()
        self.interrupt(signal.SIGINT, '--bus', 'nats', twice=twice,
                       while_running=lambda: during.update(_stream_names() - before))
        # the run's stream existed while it ran, and none of the streams that appeared then is left (another process on
        # the server may add its own; only one that outlives this check could fail it)
        self.assertTrue(during)
        self.assertEqual(during & _stream_names(), set())


def _stream_names():
    import nats

    async def names():
        connection = await nats.connect(nats_support.jetstream.DEFAULT_URL)
        try:
            return {info.config.name for info in await connection.jetstream().streams_info()}
        finally:
            await connection.close()

    return asyncio.run(names())


if __name__ == '__main__':
    unittest.main()
