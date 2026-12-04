import tarfile

import pandas as pd

from zipline.assets import assets

from zipline.data.bundles import core
from zipline.data.bcolz_minute_bars import BcolzMinuteBarReader
from zipline.data.adjustments import SQLiteAdjustmentReader

from zipline.data.bcolz_daily_bars import BcolzDailyBarReader

from zipline.testing import test_resource_path

from pluto.data.bundles.core import AbstractBundleIngester, AbstractBundleLoader
from pluto.setup import layout


class TestBundle(AbstractBundleIngester):
    def __init__(self, root_dir):
        super(TestBundle, self).__init__('test', root_dir)
        core.register('test', lambda *args: None)

    def _ingest(self, data_dir, *args, **kwargs):
        with tarfile.open(test_resource_path('example_data.tar.gz')) as tar:
            tar.extractall(data_dir, filter='data')

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        core.unregister('test')


class TestBundleLoader(AbstractBundleLoader):
    def __init__(self, root_dir, environ=None):
        self._environ = environ if environ else {}
        self._environ.setdefault('ZIPLINE_ROOT', str(layout.data(root_dir, 'test') / 'example_data' / 'root'))
        core.register('test', lambda *args: None)

    def _load(self):
        name = 'test'
        timestamp = pd.Timestamp.now(tz='UTC')
        environ = self._environ

        timestr = core.most_recent_data(name, timestamp, environ=environ)

        return core.BundleData(
            asset_finder=assets.AssetFinder(
                core.asset_db_path(name, timestr, environ=environ),
            ),
            equity_minute_bar_reader=BcolzMinuteBarReader(
                core.minute_equity_path(name, timestr, environ=environ),
            ),
            equity_daily_bar_reader=BcolzDailyBarReader(
                core.daily_equity_path(name, timestr, environ=environ),
            ),
            adjustment_reader=SQLiteAdjustmentReader(
                core.adjustment_db_path(name, timestr, environ=environ),
            )
        )
